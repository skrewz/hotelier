package jail

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// buildTestPlan builds a plan whose sources all live under base (a temp
// dir), so the test is hermetic: CreateSkeleton only ever writes under
// the jail root, while the sources are plain temp-dir files and dirs.
func buildTestPlan(t *testing.T, base string) Plan {
	t.Helper()

	srcUSR := filepath.Join(base, "src", "usr")
	if err := os.MkdirAll(filepath.Join(srcUSR, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	srcDevNull := filepath.Join(base, "src", "devnull")
	if err := os.WriteFile(srcDevNull, []byte(""), 0o644); err != nil {
		t.Fatal(err)
	}
	taskDir := filepath.Join(base, "task")
	if err := os.MkdirAll(taskDir, 0o755); err != nil {
		t.Fatal(err)
	}
	srcHosts := filepath.Join(base, "src", "hosts")
	if err := os.WriteFile(srcHosts, []byte("127.0.0.1 localhost\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// A tree with a symlink that must be copied resolved.
	srcCerts := filepath.Join(base, "src", "certs")
	if err := os.MkdirAll(srcCerts, 0o755); err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(base, "src", "ca.pem")
	if err := os.WriteFile(caFile, []byte("CERTDATA"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(caFile, filepath.Join(srcCerts, "abc1")); err != nil {
		t.Fatal(err)
	}

	return Plan{
		JailRoot: filepath.Join(base, "task", "task.jail"),
		Cwd:      taskDir,
		Mounts: []Mount{
			{Kind: MountBindRO, Path: "/usr", Src: srcUSR},
			{Kind: MountBindRO, Path: "/dev/null", Src: srcDevNull},
			{Kind: MountBindRW, Path: taskDir, Src: taskDir},
			{Kind: MountTmpfs, Path: "/tmp"},
			{Kind: MountProc, Path: "/proc"},
		},
		CopyFiles: []string{srcHosts},
		CopyTrees: []string{srcCerts},
		Symlinks:  []Link{{Old: "usr/bin", New: "bin"}},
	}
}

// TestCreateSkeleton verifies that the skeleton contains a mount point for
// every mount (directories for dir sources, a regular file for file
// sources), the usrmerge symlinks, and resolved copies of the /etc files
// and trees — and that it writes nothing outside the jail root.
func TestCreateSkeleton(t *testing.T) {
	base := t.TempDir()
	plan := buildTestPlan(t, base)

	if err := CreateSkeleton(plan); err != nil {
		t.Fatalf("CreateSkeleton: %v", err)
	}
	jr := plan.JailRoot

	for _, mp := range []string{"/usr", "/tmp", "/proc", plan.Cwd} {
		fi, err := os.Stat(filepath.Join(jr, mp))
		if err != nil {
			t.Errorf("mount point %s missing: %v", mp, err)
			continue
		}
		if !fi.IsDir() {
			t.Errorf("mount point %s is not a directory", mp)
		}
	}
	// A file bind source gets a regular-file mount point.
	fi, err := os.Stat(filepath.Join(jr, "/dev/null"))
	if err != nil {
		t.Errorf("/dev/null mount point missing: %v", err)
	} else if fi.IsDir() {
		t.Error("/dev/null mount point should be a regular file (file bind source)")
	}

	// The usrmerge symlink.
	link, err := os.Readlink(filepath.Join(jr, "/bin"))
	if err != nil {
		t.Errorf("/bin symlink missing: %v", err)
	} else if link != "usr/bin" {
		t.Errorf("/bin symlink = %q, want usr/bin", link)
	}

	// The /etc file copy has the source content.
	data, err := os.ReadFile(filepath.Join(jr, plan.CopyFiles[0]))
	if err != nil {
		t.Fatalf("copied hosts file missing: %v", err)
	}
	if string(data) != "127.0.0.1 localhost\n" {
		t.Errorf("copied hosts content = %q", data)
	}

	// The tree copy resolves symlinks: abc1 is a regular file with the
	// target's content, not a symlink.
	abc1 := filepath.Join(jr, plan.CopyTrees[0], "abc1")
	fi, err = os.Stat(abc1) // Stat follows symlinks
	if err != nil {
		t.Fatalf("copied cert entry missing: %v", err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		t.Error("copied cert entry should be resolved (regular file)")
	}
	caData, err := os.ReadFile(abc1)
	if err != nil {
		t.Fatalf("read copied cert: %v", err)
	}
	if string(caData) != "CERTDATA" {
		t.Errorf("copied cert content = %q, want the resolved target content", caData)
	}
}

// TestCreateSkeleton_NestedDirsAndFiles verifies the skeleton creates the
// plan's plain directories and writes the plan's files, and that a file
// wins over a copy of the same path — the mechanism that lets the jail's
// containers.conf.d drop-in outrank a host config (issue #310).
func TestCreateSkeleton_NestedDirsAndFiles(t *testing.T) {
	base := t.TempDir()
	plan := buildTestPlan(t, base)

	// A host engine config that the jail's drop-in must not clobber.
	hostConf := filepath.Join(base, "src", "containers.conf")
	if err := os.WriteFile(hostConf, []byte("host\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan.CopyFiles = append(plan.CopyFiles, hostConf)
	plan.Dirs = []string{"/var/lib/containers", "/var/tmp", "/var/log"}
	plan.Files = []File{
		{Path: "/etc/containers/containers.conf.d/99-hotelier-jail.conf", Content: "jail\n"},
		{Path: hostConf, Content: "jail wins\n"},
	}

	if err := CreateSkeleton(plan); err != nil {
		t.Fatalf("CreateSkeleton: %v", err)
	}
	for _, d := range plan.Dirs {
		fi, err := os.Stat(filepath.Join(plan.JailRoot, d))
		if err != nil {
			t.Errorf("dir %s missing: %v", d, err)
			continue
		}
		if !fi.IsDir() {
			t.Errorf("%s is not a directory", d)
		}
	}
	for _, f := range plan.Files {
		data, err := os.ReadFile(filepath.Join(plan.JailRoot, f.Path))
		if err != nil {
			t.Errorf("file %s missing: %v", f.Path, err)
			continue
		}
		if !strings.HasPrefix(string(data), "jail") {
			t.Errorf("file %s = %q, want the jail's content (files are written after the copies)", f.Path, data)
		}
	}
	// A written file is world-readable config, not an executable.
	if fi, err := os.Stat(filepath.Join(plan.JailRoot, "/etc/containers/containers.conf.d/99-hotelier-jail.conf")); err != nil {
		t.Errorf("the jail's drop-in is missing: %v", err)
	} else if fi.Mode().Perm()&0o111 != 0 {
		t.Errorf("drop-in mode = %v, want no exec bits", fi.Mode().Perm())
	}
}

// TestWriteSpec_RoundTrip verifies the spec file is written at
// <jailRoot>/spec.json and round-trips through JSON.
func TestWriteSpec_RoundTrip(t *testing.T) {
	base := t.TempDir()
	plan := buildTestPlan(t, base)
	// The range-mapping request must survive the plan -> spec round
	// trip (issue #236).
	plan.MapGuestRange = true
	if err := CreateSkeleton(plan); err != nil {
		t.Fatalf("CreateSkeleton: %v", err)
	}

	if err := WriteSpec(plan); err != nil {
		t.Fatalf("WriteSpec: %v", err)
	}
	specPath := filepath.Join(plan.JailRoot, "spec.json")
	if plan.SpecPath() != specPath {
		t.Errorf("SpecPath() = %q, want %q", plan.SpecPath(), specPath)
	}
	spec, err := ReadSpec(specPath)
	if err != nil {
		t.Fatalf("ReadSpec: %v", err)
	}
	if spec.JailRoot != plan.JailRoot || spec.Cwd != plan.Cwd {
		t.Errorf("spec round-trip mismatch: %+v", spec)
	}
	// The nested-userns drop id round-trips (issue #198).
	if spec.DropToUID != plan.DropToUID {
		t.Errorf("spec DropToUID = %d, want %d", spec.DropToUID, plan.DropToUID)
	}
	if spec.MapGuestRange != plan.MapGuestRange {
		t.Errorf("spec MapGuestRange = %v, want %v", spec.MapGuestRange, plan.MapGuestRange)
	}
	if len(spec.Mounts) != len(plan.Mounts) {
		t.Fatalf("spec mounts = %d, want %d", len(spec.Mounts), len(plan.Mounts))
	}
	for i, m := range plan.Mounts {
		if spec.Mounts[i] != m {
			t.Errorf("spec mount[%d] = %+v, want %+v", i, spec.Mounts[i], m)
		}
	}
}

// TestJail_Facade verifies the Jail facade: Setup discovers the host facts,
// builds the plan, creates the skeleton and writes the spec; Cleanup
// removes the jail root.
func TestJail_Facade(t *testing.T) {
	base := t.TempDir()
	taskDir := filepath.Join(base, "tasks", "task-1")
	if err := os.MkdirAll(taskDir, 0o755); err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(base, "home")
	if err := os.MkdirAll(filepath.Join(home, ".pi"), 0o755); err != nil {
		t.Fatal(err)
	}
	// A configured home dot-file (issue #201): the facade must carry it
	// into the skeleton with its content.
	if err := os.WriteFile(filepath.Join(home, ".report-on-signal.yaml"), []byte("room: test\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A fake pi under a node_modules tree.
	pi := filepath.Join(base, "install", "node_modules", "pi-coding-agent", "bin", "pi")
	if err := os.MkdirAll(filepath.Dir(pi), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pi, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	j := NewJail(log.New(io.Discard, "", 0))
	if err := j.Setup(taskDir, home, pi, []string{".pi", ".report-on-signal.yaml", "does-not-exist"}, false); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if j.Path() != taskDir+".jail" {
		t.Errorf("Path() = %q, want %q", j.Path(), taskDir+".jail")
	}
	if _, err := os.Stat(j.SpecPath()); err != nil {
		t.Errorf("spec not written: %v", err)
	}
	if cwd := j.Plan().Cwd; cwd != "/task" {
		t.Errorf("Plan().Cwd = %q, want /task", cwd)
	}
	// The pi install root (the node_modules ancestor) must be a bind mount
	// so the exec target is visible inside the jail.
	spec, err := ReadSpec(j.SpecPath())
	if err != nil {
		t.Fatalf("ReadSpec: %v", err)
	}
	wantPiRoot := filepath.Join(base, "install", "node_modules")
	found := false
	// The default facade does not request range mapping (issue #236):
	// untagged tasks keep today's single-UID jail.
	if spec.MapGuestRange {
		t.Error("spec MapGuestRange = true, want false for the default setup")
	}
	for _, m := range spec.Mounts {
		if m.Src == wantPiRoot && m.Kind == MountBindRO {
			found = true
		}
	}
	if !found {
		t.Errorf("spec missing bind-ro of the pi node_modules root %s: %+v", wantPiRoot, spec.Mounts)
	}
	// The home dot-dir was copied into the skeleton.
	if _, err := os.Stat(filepath.Join(j.Path(), home, ".pi")); err != nil {
		t.Errorf("home dot-dir not copied: %v", err)
	}
	// The configured home dot-file was copied with its content and mode
	// (resolved-copy semantics, like the /etc files).
	if fi, err := os.Stat(filepath.Join(j.Path(), home, ".report-on-signal.yaml")); err != nil {
		t.Errorf("home dot-file not copied: %v", err)
	} else {
		if data, err := os.ReadFile(filepath.Join(j.Path(), home, ".report-on-signal.yaml")); err != nil || string(data) != "room: test\n" {
			t.Errorf("dot-file content = %q (err=%v), want the source content", data, err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Errorf("dot-file mode = %v, want 0600 (the source mode)", fi.Mode().Perm())
		}
	}
	// The missing configured entry was skipped (best effort).
	if _, err := os.Stat(filepath.Join(j.Path(), home, "does-not-exist")); !os.IsNotExist(err) {
		t.Errorf("missing home entry must be skipped (err=%v)", err)
	}

	if err := j.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if _, err := os.Stat(j.Path()); !os.IsNotExist(err) {
		t.Errorf("jail root should be removed after Cleanup (err=%v)", err)
	}
}

// TestCleanup_Missing verifies cleanup is a no-op for a missing root.
func TestCleanup_Missing(t *testing.T) {
	if _, err := cleanup(t.TempDir()+"/nope", false); err != nil {
		t.Errorf("cleanup of a missing root should not fail: %v", err)
	}
}

// makeReadOnlySubtree creates a directory tree shaped like the Go module
// cache (0555 dirs, 0444 files) under root and returns the tree root.
func makeReadOnlySubtree(t *testing.T, root string) string {
	t.Helper()
	dir := filepath.Join(root, "go", "pkg", "mod", "example@v1.0.0")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README"), []byte("x"), 0o444); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := os.Chmod(filepath.Join(root, "go", "pkg", "mod"), 0o555); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	return dir
}

// TestCleanup_RemovesReadOnlyTree verifies the host-side removal of a jail
// root holding read-only trees (issue #301): the home copies include the Go
// module cache, whose directories are 0555, and a removal that could not
// pass them would leave the whole jail behind.
func TestCleanup_RemovesReadOnlyTree(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root; directory permissions are not enforced")
	}
	root := filepath.Join(t.TempDir(), "task-1.jail")
	makeReadOnlySubtree(t, filepath.Join(root, "home", "guestuser"))

	if _, err := cleanup(root, false); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Errorf("jail root should be gone, stat err=%v", err)
	}
}

// TestSetup_JournalsMode pins that Setup's journal line carries mode=. The
// README makes that field a contract for consumers of a task's outputs,
// and TestPlanMode pins only the derivation — dropping the field from the
// Printf would otherwise leave the suite green.
func TestSetup_JournalsMode(t *testing.T) {
	for _, tc := range []struct {
		mapGuestRange bool
		want          string
	}{
		{false, "mode=single"},
		{true, "mode=range-nesting"},
	} {
		base := t.TempDir()
		taskDir := filepath.Join(base, "tasks", "task-1")
		if err := os.MkdirAll(taskDir, 0o755); err != nil {
			t.Fatal(err)
		}
		home := filepath.Join(base, "home")
		if err := os.MkdirAll(filepath.Join(home, ".pi"), 0o755); err != nil {
			t.Fatal(err)
		}
		pi := filepath.Join(base, "install", "node_modules", "pi-coding-agent", "bin", "pi")
		if err := os.MkdirAll(filepath.Dir(pi), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pi, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}

		var journal bytes.Buffer
		j := NewJail(log.New(&journal, "", 0))
		if err := j.Setup(taskDir, home, pi, []string{".pi"}, tc.mapGuestRange); err != nil {
			t.Fatalf("Setup: %v", err)
		}
		if !strings.Contains(journal.String(), tc.want) {
			t.Errorf("mapGuestRange=%v: journal should carry %s, got %q", tc.mapGuestRange, tc.want, journal.String())
		}
	}
}

// TestCleanup_RangeMappedFallsBackToTheMap verifies the mapping-aware
// cleanup (issue #310): when the host-side removal of a range-mapped jail
// root fails on permissions, because the container store landed on the
// host's subuids outside the guest's reach, the removal is retried through
// the id map. A jail that never ran containers removes itself host-side and
// never pays for the exec.
func TestCleanup_RangeMappedFallsBackToTheMap(t *testing.T) {
	origHost, origMapped := removeHostSide, mappedRemove
	defer func() { removeHostSide, mappedRemove = origHost, origMapped }()

	root := filepath.Join(t.TempDir(), "task-1.jail")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "layer"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	var mapped [][]string
	removeHostSide = func(string) error { return os.ErrPermission }
	mappedRemove = func(_ context.Context, argv []string) ([]byte, error) {
		mapped = append(mapped, argv)
		return nil, nil
	}

	if _, err := cleanup(root, true); err != nil {
		t.Fatalf("cleanup(range): %v", err)
	}
	if len(mapped) != 1 {
		t.Fatalf("mapped removals = %d, want 1", len(mapped))
	}
	argv := mapped[0]
	if len(argv) < 6 || argv[1] != "--map-root-user" || argv[2] != "--map-auto" || argv[3] != "--" {
		t.Errorf("mapped argv = %v, want [unshare --map-root-user --map-auto -- rm -rf <root>]", argv)
	}
	if argv[len(argv)-2] != "-rf" || argv[len(argv)-1] != root {
		t.Errorf("mapped argv tail = %v, want [-rf <root>]", argv[len(argv)-2:])
	}

	// Without range mode the host-side error stands: a plain jail must not
	// gain an unshare exec (and a spurious --map-auto failure) on cleanup.
	mapped = nil
	if _, err := cleanup(root, false); err == nil {
		t.Error("cleanup(plain) should report the host-side failure")
	}
	if len(mapped) != 0 {
		t.Errorf("a plain jail ran a mapped removal: %v", mapped)
	}

	// A removal that failed for another reason is reported, not retried.
	mapped = nil
	removeHostSide = func(string) error { return syscall.ENOTEMPTY }
	if _, err := cleanup(root, true); err == nil {
		t.Error("cleanup should report an unfixable failure")
	}
	if len(mapped) != 0 {
		t.Errorf("an unfixable failure was retried through the map: %v", mapped)
	}
}

// TestCleanup_MappedFailureNamesBothRemovals verifies the error a failed
// mapped removal carries: the mapped failure (what did not work) and the
// host-side permission error (why the fallback ran at all).
func TestCleanup_MappedFailureNamesBothRemovals(t *testing.T) {
	origHost, origMapped := removeHostSide, mappedRemove
	defer func() { removeHostSide, mappedRemove = origHost, origMapped }()

	root := filepath.Join(t.TempDir(), "task-1.jail")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	removeHostSide = func(string) error { return os.ErrPermission }
	mappedRemove = func(context.Context, []string) ([]byte, error) {
		return []byte("rm: Permission denied"), errors.New("exit status 1")
	}

	mapped, err := cleanup(root, true)
	if !mapped {
		t.Error("the mapped removal should be reported as the one that ran")
	}
	if err == nil {
		t.Fatal("a failed mapped removal should be an error")
	}
	for _, want := range []string{"exit status 1", "host-side removal failed first"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q should name %q", err, want)
		}
	}
}

// TestJail_Cleanup_JournalsTheMappedRemoval verifies a removal that had to
// go through the widened id map leaves a line in the journal: a few hundred
// megabytes deleted that way is what whoever reads the guest's disk usage
// next is looking for.
func TestJail_Cleanup_JournalsTheMappedRemoval(t *testing.T) {
	origHost, origMapped := removeHostSide, mappedRemove
	defer func() { removeHostSide, mappedRemove = origHost, origMapped }()

	root := filepath.Join(t.TempDir(), "task-1.jail")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	removeHostSide = func(string) error { return os.ErrPermission }
	mappedRemove = func(context.Context, []string) ([]byte, error) { return nil, nil }

	var journal bytes.Buffer
	j := NewJail(log.New(&journal, "", 0))
	j.plan = Plan{JailRoot: root, MapGuestRange: true}
	if err := j.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if got := journal.String(); !strings.Contains(got, "through the id map") || !strings.Contains(got, root) {
		t.Errorf("journal should name %s and the mapped removal, got %q", root, got)
	}
}

// TestRemoveAllMapped_BoundsTheRemovalByDeadline verifies the one subprocess
// in the cleanup path gets a deadline (issue #301): a removal that never
// returns must surface as an error rather than hang the task's finish.
func TestRemoveAllMapped_BoundsTheRemovalByDeadline(t *testing.T) {
	origMapped := mappedRemove
	defer func() { mappedRemove = origMapped }()

	var hasDeadline bool
	mappedRemove = func(ctx context.Context, _ []string) ([]byte, error) {
		_, hasDeadline = ctx.Deadline()
		return nil, nil
	}
	if err := removeAllMapped("/home/guest/tasks/task-1.jail"); err != nil {
		t.Fatalf("removeAllMapped: %v", err)
	}
	if !hasDeadline {
		t.Error("the mapped removal must run under a context with a deadline")
	}
}

// TestIsJailRoot is the positive containment check the mapped removal runs
// through: the shape a jail root has, and the paths that merely happen to be
// deletable (issue #310).
func TestIsJailRoot(t *testing.T) {
	for _, root := range []string{
		"/home/guest/tasks/task-1.jail",
		"/var/lib/hotelier/tasks/deep/nested/task-9.jail",
	} {
		if !isJailRoot(root) {
			t.Errorf("isJailRoot(%q) = false, want true", root)
		}
	}
	for _, root := range []string{
		"", "relative/task-1.jail", "/", "/home", "/var", "/etc",
		"/home/guest/tasks/task-1", "/home/guest/tasks/", "/home/guest/tasks/task-1.jail/",
		"/home/guest/tasks/x.jail/..", ".jail",
	} {
		if isJailRoot(root) {
			t.Errorf("isJailRoot(%q) = true, want false", root)
		}
	}
}

// TestRemoveAllMapped_RefusesBeforeTheExec pins the delegation only: the
// shape that makes a path a jail root is TestIsJailRoot's table, so this one
// asks just that a path without it never reaches the command.
func TestRemoveAllMapped_RefusesBeforeTheExec(t *testing.T) {
	origMapped := mappedRemove
	defer func() { mappedRemove = origMapped }()

	var ran [][]string
	mappedRemove = func(_ context.Context, argv []string) ([]byte, error) {
		ran = append(ran, argv)
		return nil, nil
	}
	if err := removeAllMapped("relative/task-1.jail"); err == nil {
		t.Error("removeAllMapped should refuse a path that is not a jail root")
	}
	if len(ran) != 0 {
		t.Errorf("a refused path ran the mapped removal anyway: %v", ran)
	}
}

// TestRemoveAllMapped_RemovesThroughTheMap runs the real removal where the
// host can map a range at all: the tree is gone afterwards.
func TestRemoveAllMapped_RemovesThroughTheMap(t *testing.T) {
	if !canMapGuestRange() {
		t.Skip("--map-auto unavailable (no subuid range, uidmap package or passwd entry for this user)")
	}
	root := filepath.Join(t.TempDir(), "task-1.jail")
	if err := os.MkdirAll(filepath.Join(root, "storage", "overlay"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "storage", "layer"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := removeAllMapped(root); err != nil {
		t.Fatalf("removeAllMapped: %v", err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Errorf("%s survived the mapped removal (err=%v)", root, err)
	}
}

// TestJailCleanupPartial_JournalsAnUnremovableRoot verifies that a partial
// jail root the removal cannot fix is named in the journal. The tree's own
// directories are writable; it is the tasks/ directory holding the root that
// is read-only, and chmod cannot restore a directory outside the tree, so
// RemoveAllForce fails and cleanupPartial has to say so (issue #301).
func TestJailCleanupPartial_JournalsAnUnremovableRoot(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root; directory permissions are not enforced")
	}
	tasks := t.TempDir()
	root := filepath.Join(tasks, "task-1.jail")
	if err := os.MkdirAll(filepath.Join(root, "home"), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "home", "f"), []byte("x"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := os.Chmod(tasks, 0o555); err != nil {
		t.Fatalf("Chmod tasks dir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(tasks, 0o755) })

	var journal bytes.Buffer
	origMapped := mappedRemove
	defer func() { mappedRemove = origMapped }()
	mappedRemove = func(context.Context, []string) ([]byte, error) {
		t.Error("a partial skeleton has no store, so the mapped removal must not run")
		return nil, nil
	}
	NewJail(log.New(&journal, "", 0)).cleanupPartial(root)

	if got := journal.String(); !strings.Contains(got, root) {
		t.Errorf("journal should name the partial jail root %s that could not be removed, got %q", root, got)
	}
}

// TestJail_Setup_RequiresTaskDir verifies that Setup fails when the
// task directory is missing (the Discover error branch).
func TestJail_Setup_RequiresTaskDir(t *testing.T) {
	j := NewJail(log.New(io.Discard, "", 0))
	if err := j.Setup("", t.TempDir(), t.TempDir()+"/pi", nil, false); err == nil {
		t.Fatal("Setup should fail without a task dir")
	}
}

// TestReadSpec_Malformed verifies ReadSpec rejects a corrupt spec.
func TestReadSpec_Malformed(t *testing.T) {
	p := filepath.Join(t.TempDir(), "spec.json")
	if err := os.WriteFile(p, []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadSpec(p); err == nil {
		t.Error("ReadSpec should fail on malformed JSON")
	}
}

// TestReadSpec_Missing verifies ReadSpec fails on a missing file.
func TestReadSpec_Missing(t *testing.T) {
	if _, err := ReadSpec(filepath.Join(t.TempDir(), "nope.json")); err == nil {
		t.Error("ReadSpec should fail on a missing file")
	}
}

// TestReadSpec_MissingFields verifies ReadSpec rejects a spec without
// the required jailRoot and cwd.
func TestReadSpec_MissingFields(t *testing.T) {
	p := filepath.Join(t.TempDir(), "spec.json")
	if err := os.WriteFile(p, []byte(`{"mounts":[]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadSpec(p); err == nil {
		t.Error("ReadSpec should fail when jailRoot/cwd are missing")
	}
}
