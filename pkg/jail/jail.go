// Package jail builds and runs per-task filesystem jails for the pi
// subprocess using unprivileged user, mount and pid namespaces
// (unshare(1), user_namespaces(7)).
//
// The jail replaces the former chroot approach (issue #51). A chroot
// gives path confinement only: no /proc, no device nodes, and a
// hand-picked set of binaries and libraries that silently drifts as the
// host toolchain changes. The namespace jail instead reuses the host's
// real /usr (bind-mounted read-only), mounts a scoped /proc and the
// device nodes the agent needs, and gives the subprocess a private
// /tmp and a private copy of the /etc files and the home paths (dirs
// and dot-files, per the guest's home_copies config — issue #201) it
// relies on. This is the same mechanism bubblewrap/Flatpak, rootless
// podman and the AI-agent CLIs use.
//
// Write isolation: every mount into the jail is explicitly read-only
// except the task directory itself, which is the single intentional
// read-write path. Writes to /usr, the pi install, /etc and the home
// paths cannot reach the host: /usr and the pi install are ro binds,
// /etc files and the home paths are per-task copies, and /tmp is a fresh
// tmpfs.
//
// One caveat belongs to range-mapped mode only (issue #310): there the
// command owns a mount namespace, so it can shadow a read-only path with a
// mount of its own. Nothing reaches the host — the jail's own mounts stay
// locked against it — but such a task can no longer be shown to have used
// the host's toolchain. The mode is chosen per guest, so that is every task
// on such a guest; Setup's journal line names it.
//
// Process model: the guest spawns
//
//	unshare --map-root-user --mount --pid --fork --forward-signals \
//	    --kill-child=SIGKILL -- <guest> -jail-child <spec.json> -- <pi> <args...>
//
// For tasks that need a nested container runtime (rootless podman, see
// issue #236) the outer unshare additionally gets --map-auto, mapping
// the guest user's subuid/subgid block into the outer namespace, and
// the nested-namespace drop mirrors that whole mapping and gives the
// command a mount namespace of its own. Such a plan also shapes the
// jail's filesystem for the engine: tmpfs at /sys/fs/cgroup and /run, a
// writable /var for the container store, /etc/containers copied and the
// jail's own engine and storage config beside it (issue #310).
//
// The unshare(1) binary creates the namespaces and maps the guest's uid
// to root inside them (no capabilities required). Its forked child —
// this package's RunChild, reached via the guest binary's -jail-child
// flag — performs the bind mounts, mounts /proc, pivots the root to the
// jail, drops into a nested user namespace (so pi holds no capabilities
// in the outer one — issue #198) and execs pi. The --fork is mandatory:
// a process that created a pid namespace (and is not pid 1 in it) cannot
// fork after mounting inside it (verified on kernel 7.1 and 7.2), so the
// child must be forked into the namespace by unshare.
package jail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"hotelier/pkg/fsutil"
)

// DropID is the uid/gid the command is mapped to inside the nested user
// namespace the jail child creates before exec'ing it (issue #198). The
// mapping is a single entry: the outer root (A:0, the guest user on the
// host) becomes <DropID> in the inner namespace B — non-root, so the
// command holds no capabilities in B and, being in a child user
// namespace, none in A either. The inner id is arbitrary non-zero; 1000
// mirrors the typical guest uid.
const DropID = 1000

// RangeMapFlags returns the unshare(1) arguments that map a user's own id
// and their whole subordinate id range into a new user namespace
// (unshare(1)). They are a pairing: the spawn that builds a jail and the
// removal that finishes one off must both use them, because the removal only
// reaches the files the spawn's mapping created — if the mapping changed, a
// mapped removal would stop reaching the container store and issue #310's
// leftovers would return silently. This is their single home, and each call
// gets its own slice so no caller can edit what the package's one
// widened-ownership command executes.
func RangeMapFlags() []string { return []string{"--map-root-user", "--map-auto"} }

// jailRootSuffix is what makes a task directory's sibling a jail root: the
// plan builds <taskDir> + jailRootSuffix.
const jailRootSuffix = ".jail"

// The two jail modes named in the journal. range-nesting is the mode whose
// command owns a mount namespace, so a reader of the journal can tell a
// task whose toolchain view the command could shadow (issue #310).
const (
	modeSingle       = "single"
	modeRangeNesting = "range-nesting"
)

// MountKind is the kind of a jail mount.
type MountKind string

const (
	// MountBindRO bind-mounts a host path read-only at the same path.
	MountBindRO MountKind = "bind-ro"
	// MountBindRW bind-mounts a host path read-write at the same path.
	// The task directory is the only read-write mount.
	MountBindRW MountKind = "bind-rw"
	// MountTmpfs mounts a fresh tmpfs (e.g. /tmp).
	MountTmpfs MountKind = "tmpfs"
	// MountProc mounts a scoped /proc for the new pid namespace.
	MountProc MountKind = "proc"
)

// Mount is one mount performed by the jail child before pivot_root.
//
// Path is the mount point inside the jail (an absolute path; it is
// resolved against the jail root before the pivot, so /usr means
// <jailRoot>/usr). Src is the host source for bind mounts. In
// production Path equals Src (the jail mirrors host absolute paths);
// they may differ in tests. Opts carries comma-separated data options
// for tmpfs mounts (empty for the others); Flags carries MS_* mount
// flags (e.g. MS_NODEV for /dev).
//
// MS_NODEV must be passed as a flag, not in Opts: inside a user
// namespace the VFS rejects the nodev/noexec/nosuid data options with
// EINVAL (verified on kernels 7.1 and 7.2) while the corresponding
// flags are accepted.
type Mount struct {
	Kind  MountKind `json:"kind"`
	Path  string    `json:"path"`
	Src   string    `json:"src,omitempty"`
	Opts  string    `json:"opts,omitempty"`
	Flags int       `json:"flags,omitempty"`
}

// Link is a symlink created in the skeleton, relative to the jail root
// (e.g. the usrmerge shims bin -> usr/bin).
type Link struct {
	Old string `json:"old"`
	New string `json:"new"`
}

// File is a file the skeleton writes into the jail root with fixed
// content, addressed like a mount path (absolute in jail terms, resolved
// against the jail root). The config files a jail owns are written this
// way (issue #310), after the copy lists, so a jail file overrides a host
// file copied to the same path. They are world-readable, and no secret
// belongs in one.
type File struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

// Plan describes a complete jail: where its root lives, what the
// subprocess's working directory is, and how the root filesystem is
// assembled. It is built by BuildPlan from host facts (Discover) and is
// pure data — no privileges are needed to build it.
type Plan struct {
	JailRoot string  `json:"jailRoot"`
	Cwd      string  `json:"cwd"`
	Mounts   []Mount `json:"mounts"`
	// DevNodes are the device node names ("null", "zero", ...) the
	// jail child bind-mounts from the host into the fresh /dev tmpfs.
	// Device nodes cannot be mknod'ed without CAP_MKNOD in the init
	// user namespace (kernel fs/namei.c do_mknod), so they are bound
	// from the host — the same approach bubblewrap takes.
	DevNodes  []string `json:"devNodes,omitempty"`
	CopyFiles []string `json:"copyFiles,omitempty"`
	CopyTrees []string `json:"copyTrees,omitempty"`
	Symlinks  []Link   `json:"symlinks,omitempty"`
	// Dirs are directories the skeleton creates that are not mount points:
	// a nested container runtime wants a writable /var whose container store
	// lives on the jail's own filesystem (issue #310).
	Dirs []string `json:"dirs,omitempty"`
	// Files are the jail's own config files (issue #310). Like the copy
	// lists they are consumed host-side by CreateSkeleton.
	Files []File `json:"files,omitempty"`
	// DropToUID is the id the jail child maps itself to in the nested
	// user namespace before exec (see DropID). Zero means the child
	// falls back to DropID. Ignored when MapGuestRange is set: the
	// mirrored map puts the command at uid 0 in the nested namespace.
	DropToUID int `json:"dropToUID,omitempty"`
	// MapGuestRange requests the range-mapped jail mode (issue #236):
	// the outer user namespace additionally maps the guest user's
	// subuid/subgid block (unshare --map-auto), and the nested-namespace
	// drop mirrors that whole mapping instead of the single DropToUID
	// entry, so a nested container runtime (rootless podman) can work
	// inside the jail. False (the default) keeps today's single-UID
	// mapping and identical isolation.
	MapGuestRange bool `json:"mapGuestRange,omitempty"`
}

// SpecPath is the location of the spec file inside the jail root. The
// spec is written into the jail root so the jail child can read it at
// /spec.json after the pivot.
func (p Plan) SpecPath() string {
	return filepath.Join(p.JailRoot, "spec.json")
}

// Mode names the plan's mode for the journal. The README makes mode= a
// contract — a consumer of a task's outputs treats a range-nesting task's
// binaries as unaudited — so it is derived from the plan here rather than
// spelled out at each log call site.
func (p Plan) Mode() string {
	if p.MapGuestRange {
		return modeRangeNesting
	}
	return modeSingle
}

// Spec is what the jail child reads: everything it needs to assemble the
// root filesystem and exec the command. (The Plan's copy lists are
// consumed host-side by CreateSkeleton and are not needed by the child.)
type Spec struct {
	JailRoot string  `json:"jailRoot"`
	Cwd      string  `json:"cwd"`
	Mounts   []Mount `json:"mounts"`
	// DevNodes are the device node names bind-mounted into /dev by the
	// jail child (see Plan.DevNodes).
	DevNodes []string `json:"devNodes,omitempty"`
	// DropToUID is the id the jail child maps itself to in the nested
	// user namespace before exec (see Plan.DropToUID). Ignored when
	// MapGuestRange is set (the mirrored map yields uid 0 there).
	DropToUID int `json:"dropToUID,omitempty"`
	// MapGuestRange selects the range-mapped drop (see Plan.MapGuestRange,
	// issue #236): the child mirrors the outer namespace's uid/gid maps
	// into a multi-entry nested map instead of the single DropToUID entry.
	MapGuestRange bool `json:"mapGuestRange,omitempty"`
}

// ReadSpec reads and validates a spec file.
func ReadSpec(path string) (Spec, error) {
	var s Spec
	data, err := os.ReadFile(path)
	if err != nil {
		return s, fmt.Errorf("read jail spec %s: %w", path, err)
	}
	if err := json.Unmarshal(data, &s); err != nil {
		return s, fmt.Errorf("parse jail spec %s: %w", path, err)
	}
	if s.JailRoot == "" || s.Cwd == "" {
		return s, fmt.Errorf("jail spec %s: jailRoot and cwd are required", path)
	}
	return s, nil
}

// Jail is a per-task jail: a skeleton directory on the host plus the
// spec the jail child consumes. It mirrors the old chroot.Jail API so
// the handler wiring stays the same shape.
type Jail struct {
	plan Plan
	log  *log.Logger
}

// NewJail creates a Jail. A nil logger is defaulted to a discarding one.
func NewJail(logger *log.Logger) *Jail {
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	return &Jail{log: logger}
}

// Setup discovers the host facts, builds the plan, creates the skeleton
// and writes the spec. A failed Setup removes the partial jail root the
// skeleton step created, so the caller has nothing to clean up. The jail
// root is a sibling of the task directory (<taskDir>.jail), so the
// task-directory sweep covers it. homeCopies is the configured set of home
// paths to copy (relative to homeDir); nil or empty selects the built-in
// default set (issue #201). mapGuestRange selects the range-mapped mode for
// nested container runtimes such as rootless podman (issue #236); false
// keeps today's single-UID mapping.
func (j *Jail) Setup(taskDir, homeDir, piPath string, homeCopies []string, mapGuestRange bool) error {
	facts, err := Discover(taskDir, homeDir, piPath, homeCopies)
	if err != nil {
		return err
	}
	// Not a host fact: the caller decides it (issue #306 — the capabilities
	// the guest advertises, or the task's tags), carried like this
	// so BuildPlan stays the single place the plan is composed.
	facts.MapGuestRange = mapGuestRange
	plan, err := BuildPlan(facts)
	if err != nil {
		return err
	}
	if err := CreateSkeleton(plan); err != nil {
		// Remove the partial skeleton so a failed setup leaves no debris
		// behind; a removal that fails is journalled (issue #301).
		j.cleanupPartial(plan.JailRoot)
		return err
	}
	if err := WriteSpec(plan); err != nil {
		j.cleanupPartial(plan.JailRoot)
		return err
	}
	j.plan = plan
	j.log.Printf("jail ready: root=%s cwd=%s mounts=%d copies=%d symlinks=%d mode=%s",
		plan.JailRoot, plan.Cwd, len(plan.Mounts),
		len(plan.CopyFiles)+len(plan.CopyTrees), len(plan.Symlinks), plan.Mode())
	return nil
}

// Path is the jail root on the host.
func (j *Jail) Path() string { return j.plan.JailRoot }

// SpecPath is the spec file inside the jail root.
func (j *Jail) SpecPath() string { return j.plan.SpecPath() }

// Plan returns the built plan (for inspection and testing).
func (j *Jail) Plan() Plan { return j.plan }

// Cleanup removes the jail root. The namespace mounts die with the pi
// process tree, so this is a forceful RemoveAll; if an orphaned process
// still pins the mounts the removal fails with EBUSY and is reported. The
// force matters: the home copies include read-only trees (issue #301). A
// range-mapped jail that ran containers is finished off through the id map
// (see cleanup, issue #310), and which removal did the job is journalled —
// a few hundred MB deleted from a widened-ownership namespace should be
// visible to whoever reads the guest's disk usage next.
func (j *Jail) Cleanup() error {
	mapped, err := cleanup(j.plan.JailRoot, j.plan.MapGuestRange)
	switch {
	case mapped && err == nil:
		j.log.Printf("removed jail root %s through the id map", j.plan.JailRoot)
	case mapped:
		j.log.Printf("failed to remove jail root %s through the id map: %v", j.plan.JailRoot, err)
	}
	return err
}

// cleanup removes a jail root and reports whether the mapped removal ran.
// rangeMapped is the plan's mode: only a range-mapped jail can hold files
// the host cannot unlink, so a plain jail never pays for an unshare exec.
func cleanup(root string, rangeMapped bool) (bool, error) {
	if root == "" {
		return false, nil
	}
	if _, err := os.Stat(root); os.IsNotExist(err) {
		return false, nil
	}
	hostErr := removeHostSide(root)
	if hostErr == nil || !rangeMapped || !errors.Is(hostErr, fs.ErrPermission) {
		return false, hostErr
	}
	// A range-mapped jail that ran containers holds files the guest cannot
	// unlink: unpacking an image layer chowns across the subuid range, and
	// two namespaces down those ids land on the host's own subordinate ids,
	// outside what the guest owns (issue #310). This is issue #301's failure
	// class — leftovers until the disk fills — at about 300 MB a task. The
	// host-side error is quoted too: it is the half that says why the
	// fallback was needed at all.
	mappedErr := removeAllMapped(root)
	if mappedErr != nil {
		return true, fmt.Errorf("%w (host-side removal failed first: %v)", mappedErr, hostErr)
	}
	return true, nil
}

// removeHostSide is the host-side removal. It is a variable so the mapping
// fallback can be exercised without a store the caller cannot reach.
var removeHostSide = fsutil.RemoveAllForce

// mappedRemovalTimeout bounds the mapped removal. It is generous because
// deleting a multi-gigabyte container store takes minutes — but the removal
// must end in an error rather than never: cleanup runs synchronously in the
// task's finish path, and a removal that hangs there skips the escalation
// issue #301 put in place. The deadline bounds the wait, not the work: an rm
// stuck in an uninterruptible (D) state outlives the SIGKILL exec sends, and
// no caller-side timeout reaches it either — such a leftover is reported by
// whatever eventually unblocks, not here.
const mappedRemovalTimeout = 15 * time.Minute

// removeAllMapped deletes root from inside a user namespace that maps the
// guest's whole id range (RangeMapFlags() — the same pairing the spawn uses),
// where every id the store was chowned to is the caller's own. It is the
// removal the issue #310 probes measured: RemoveAll on such a tree fails,
// the mapped one succeeds. This is the one command in the package that runs
// with widened ownership, so the path must look like a jail root rather
// than merely be deletable.
func removeAllMapped(root string) error {
	if !isJailRoot(root) {
		return fmt.Errorf("jail: refusing to remove %q through the id map: not a jail root", root)
	}
	unsharePath, err := exec.LookPath("unshare")
	if err != nil {
		return fmt.Errorf("jail: locate unshare for the mapped removal: %w", err)
	}
	rmPath, err := exec.LookPath("rm")
	if err != nil {
		return fmt.Errorf("jail: locate rm for the mapped removal: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), mappedRemovalTimeout)
	defer cancel()
	argv := []string{unsharePath}
	argv = append(argv, RangeMapFlags()...)
	argv = append(argv, "--", rmPath, "-rf", root)
	out, err := mappedRemove(ctx, argv)
	if err != nil {
		return fmt.Errorf("jail: remove %s through the id map: %w: %s", root, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// isJailRoot reports whether root has the shape of a jail root: an absolute
// path already cleaned (so no trailing separator, which would invite rm to
// follow a symlinked root), more than one element deep, whose last element
// carries the jail suffix. That suffix is what makes it a jail root and not
// merely a directory the widened mapping could delete.
func isJailRoot(root string) bool {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || filepath.Dir(root) == "/" {
		return false
	}
	return strings.HasSuffix(filepath.Base(root), jailRootSuffix)
}

// mappedRemove runs a mapped-removal command line under ctx's deadline. It
// is a variable so a test can pin the argv without deleting anything.
var mappedRemove = func(ctx context.Context, argv []string) ([]byte, error) {
	return exec.CommandContext(ctx, argv[0], argv[1:]...).CombinedOutput()
}

// cleanupPartial removes the jail root a failed setup step left behind. The
// step's own error is the one worth returning, so a removal that fails here
// is journalled instead: the next start's sweep force-removes the leftover
// (issue #301), but the journal should still say it could not be removed at
// the time. Removal here is host-side only: a step that failed part-way
// never built the container store the id map exists to reach, so the mapped
// branch would be an exec that gains nothing (issue #310).
func (j *Jail) cleanupPartial(root string) {
	if _, err := cleanup(root, false); err != nil {
		j.log.Printf("failed to remove partial jail root %s: %v", root, err)
	}
}
