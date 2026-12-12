package jail

import (
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// TestBuildPlan_MapGuestRange verifies the range-mapping request (issue
// #236) is carried from the facts into the plan (and hence into the
// spec the child reads).
func TestBuildPlan_MapGuestRange(t *testing.T) {
	f := Facts{
		TaskDir:       "/home/guest/tasks/task-1",
		PiRoot:        "/usr/local/lib/node_modules",
		USRDirs:       []string{"/usr"},
		MapGuestRange: true,
	}
	p, err := BuildPlan(f)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	if !p.MapGuestRange {
		t.Error("MapGuestRange = false, want true when the facts request it")
	}
}

// mountAt returns the mount planned at path.
func mountAt(p Plan, path string) Mount {
	for _, m := range p.Mounts {
		if m.Path == path {
			return m
		}
	}
	return Mount{}
}

// TestBuildPlan_NestedRuntimeLayout verifies the filesystem shape a nested
// container runtime needs (issue #310) and, just as importantly, that it
// appears in range-mapped mode only: a guest that does not advertise the
// podman capability must get exactly today's jail.
func TestBuildPlan_NestedRuntimeLayout(t *testing.T) {
	facts := func(rangeMode, tun, containers bool) Facts {
		return Facts{
			TaskDir:          "/home/guest/tasks/task-1",
			HomeDir:          "/home/guest",
			PiRoot:           "/usr/local/lib/node_modules",
			USRmerged:        true,
			USRDirs:          []string{"/usr"},
			DevNodes:         []string{"null", "zero"},
			HasTunNode:       tun,
			HasContainersDir: containers,
			MapGuestRange:    rangeMode,
		}
	}

	fileContents := func(files []File) map[string]string {
		out := make(map[string]string, len(files))
		for _, f := range files {
			out[f.Path] = f.Content
		}
		return out
	}

	t.Run("range mode gets the nested layout", func(t *testing.T) {
		p, err := BuildPlan(facts(true, true, true))
		if err != nil {
			t.Fatalf("BuildPlan: %v", err)
		}
		// The engine probes /sys/fs/cgroup with a statfs before it will run
		// anything, and cgroupfs cannot enter a user namespace: see the note
		// on that mount in containers.go.
		if m := mountAt(p, "/sys/fs/cgroup"); m.Kind != MountTmpfs {
			t.Errorf("/sys/fs/cgroup mount = %+v, want tmpfs", m)
		}
		// The engine's runtime dir, netns files and runroot live under /run.
		if m := mountAt(p, "/run"); m.Kind != MountTmpfs {
			t.Errorf("/run mount = %+v, want tmpfs", m)
		}
		// Writable directories on the jail's own filesystem.
		for _, want := range []string{"/var/lib/containers", "/var/tmp", "/var/log"} {
			if !contains(p.Dirs, want) {
				t.Errorf("Dirs missing %s: %v", want, p.Dirs)
			}
		}
		// policy.json and registries.conf come from the host; the jail's own
		// engine config rides in as a containers.conf.d drop-in, so a host
		// main file survives beside it, and its storage config is written
		// alongside.
		if !contains(p.CopyTrees, "/etc/containers") {
			t.Errorf("CopyTrees missing /etc/containers: %v", p.CopyTrees)
		}
		conf := fileContents(p.Files)
		containersConf, ok := conf["/etc/containers/containers.conf.d/99-hotelier-jail.conf"]
		if !ok {
			t.Fatalf("Files missing the jail's containers.conf.d drop-in: %v", p.Files)
		}
		// What the jail promises the engine is pinned here; why each setting
		// is what it is is on the constants in containers.go.
		for _, want := range []string{`cgroups = "disabled"`, `netns = "none"`} {
			if !strings.Contains(containersConf, want) {
				t.Errorf("containers.conf missing %s:\n%s", want, containersConf)
			}
		}
		storageConf, ok := conf["/etc/containers/storage.conf"]
		if !ok {
			t.Fatalf("Files missing /etc/containers/storage.conf: %v", p.Files)
		}
		for _, want := range []string{`graphroot = "/var/lib/containers/storage"`, `driver = "overlay"`} {
			if !strings.Contains(storageConf, want) {
				t.Errorf("storage.conf missing %s:\n%s", want, storageConf)
			}
		}
		// Nested container networking needs the tun node (pasta and
		// slirp4netns open /dev/net/tun).
		if !contains(p.DevNodes, "net/tun") {
			t.Errorf("DevNodes = %v, want net/tun when the host has the node", p.DevNodes)
		}
		if !contains(p.DevNodes, "null") {
			t.Errorf("DevNodes = %v, want the base nodes kept as well", p.DevNodes)
		}
	})

	t.Run("a host without the tun node promises no tun", func(t *testing.T) {
		p, err := BuildPlan(facts(true, false, true))
		if err != nil {
			t.Fatalf("BuildPlan: %v", err)
		}
		if contains(p.DevNodes, "net/tun") {
			t.Errorf("DevNodes = %v, want no net/tun when /dev/net/tun is absent", p.DevNodes)
		}
	})

	// The host's /etc/containers is copied best effort, like every other
	// copy source; the jail's own config files are written either way.
	t.Run("a host without /etc/containers", func(t *testing.T) {
		p, err := BuildPlan(facts(true, true, false))
		if err != nil {
			t.Fatalf("BuildPlan: %v", err)
		}
		if contains(p.CopyTrees, "/etc/containers") {
			t.Errorf("CopyTrees = %v, want no /etc/containers copy", p.CopyTrees)
		}
		if len(p.Files) == 0 {
			t.Error("the jail config files must be written even without a host /etc/containers")
		}
	})

	t.Run("a plain jail is untouched", func(t *testing.T) {
		p, err := BuildPlan(facts(false, true, true))
		if err != nil {
			t.Fatalf("BuildPlan: %v", err)
		}
		for _, path := range []string{"/run", "/sys/fs/cgroup"} {
			if m := mountAt(p, path); m.Kind != "" {
				t.Errorf("unexpected mount %s = %+v in a plain jail", path, m)
			}
		}
		if len(p.Dirs) != 0 || len(p.Files) != 0 {
			t.Errorf("plain jail gained nested layout entries: dirs=%v files=%d", p.Dirs, len(p.Files))
		}
		if contains(p.CopyTrees, "/etc/containers") || contains(p.DevNodes, "net/tun") {
			t.Errorf("plain jail gained nested entries: trees=%v nodes=%v", p.CopyTrees, p.DevNodes)
		}
	})
}

// TestBuildPlan_JailRootPassesTheRemovalGuard ties the destructive removal's
// containment check to the path the plan actually builds: if the two ever
// disagree, mapped cleanup would start refusing real jails and issue #310's
// store would outlive the task again.
func TestBuildPlan_JailRootPassesTheRemovalGuard(t *testing.T) {
	p, err := BuildPlan(Facts{
		TaskDir: "/home/guest/tasks/task-1",
		PiRoot:  "/usr/local/lib/node_modules",
	})
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	if !isJailRoot(p.JailRoot) {
		t.Errorf("the plan's jail root %q would be refused by the mapped removal", p.JailRoot)
	}
}

// TestBuildPlan_USRmerged verifies the plan for a usr-merged host (the
// devvm layout): /usr is bind-mounted read-only, the pi install root is
// bind-mounted read-only, the task dir is the single read-write bind,
// /tmp is a fresh tmpfs, /proc is mounted, /etc files and home dot-dirs
// are copied, and usrmerge symlinks are created.
func TestBuildPlan_USRmerged(t *testing.T) {
	f := Facts{
		TaskDir:       "/home/guest/tasks/task-1-abc123",
		HomeDir:       "/home/guest",
		PiRoot:        "/usr/local/lib/node_modules",
		USRmerged:     true,
		USRDirs:       []string{"/usr"},
		DevNodes:      []string{"null", "zero", "urandom", "tty"},
		EtcFiles:      []string{"/etc/hosts", "/etc/resolv.conf"},
		HasCertDir:    true,
		HomeCopyTrees: []string{".pi", ".tokens"},
		HomeCopyFiles: []string{".report-on-signal.yaml"},
	}
	p, err := BuildPlan(f)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}

	if p.JailRoot != "/home/guest/tasks/task-1-abc123.jail" {
		t.Errorf("JailRoot = %q, want the task dir + \".jail\"", p.JailRoot)
	}
	if p.Cwd != "/task" {
		t.Errorf("Cwd = %q, want the fixed jail path /task", p.Cwd)
	}
	// The nested-userns drop id is explicit in the plan (issue #198).
	if p.DropToUID != DropID {
		t.Errorf("DropToUID = %d, want %d", p.DropToUID, DropID)
	}
	// Range mapping is off unless the caller asks for it (issue #236):
	// untagged tasks must keep today's single-UID mapping.
	if p.MapGuestRange {
		t.Error("MapGuestRange = true, want false for the default plan")
	}

	mounts := make(map[string]Mount, len(p.Mounts))
	for _, m := range p.Mounts {
		mounts[m.Path] = m
	}

	// /usr is read-only.
	if m := mounts["/usr"]; m.Kind != MountBindRO || m.Src != "/usr" {
		t.Errorf("/usr mount = %+v, want bind-ro of /usr", m)
	}
	// /dev is a fresh tmpfs, not mode 1777 (O_CREAT on device files is
	// denied in a sticky+world-writable dir inside a user namespace);
	// nodev is a flag, not a data option, inside a user namespace.
	if m := mounts["/dev"]; m.Kind != MountTmpfs || m.Opts != "mode=755" || m.Flags != int(unix.MS_NODEV) {
		t.Errorf("/dev mount = %+v, want tmpfs mode=755 with MS_NODEV", m)
	}
	// Device nodes are bound by the child, not planned as mounts.
	if len(p.DevNodes) != 4 || p.DevNodes[0] != "null" {
		t.Errorf("DevNodes = %v, want the discovered node names", p.DevNodes)
	}
	for path := range mounts {
		if strings.HasPrefix(path, "/dev/") {
			t.Errorf("device node %s planned as a mount: %+v (the child binds them)", path, mounts[path])
		}
	}
	// The pi install root is read-only (the exec target must be visible).
	if m := mounts["/usr/local/lib/node_modules"]; m.Kind != MountBindRO || m.Src != "/usr/local/lib/node_modules" {
		t.Errorf("pi root mount = %+v, want bind-ro", m)
	}
	// The task dir is the ONLY read-write bind, at its fixed jail path.
	if m := mounts["/task"]; m.Kind != MountBindRW || m.Src != "/home/guest/tasks/task-1-abc123" {
		t.Errorf("task dir mount = %+v, want bind-rw of the host task dir at /task", m)
	}
	for path, m := range mounts {
		if m.Kind == MountBindRW && path != "/task" {
			t.Errorf("unexpected read-write bind at %s: %+v (the task dir must be the only rw path)", path, m)
		}
	}
	// /tmp is a fresh tmpfs, /proc is mounted.
	if m := mounts["/tmp"]; m.Kind != MountTmpfs {
		t.Errorf("/tmp mount = %+v, want tmpfs", m)
	}
	if m := mounts["/proc"]; m.Kind != MountProc {
		t.Errorf("/proc mount = %+v, want proc", m)
	}

	// /etc files are copied (not mounted): the host's /etc/resolv.conf is a
	// symlink on systemd-resolved hosts and cannot be a bind target.
	for _, f := range []string{"/etc/hosts", "/etc/resolv.conf"} {
		if !contains(p.CopyFiles, f) {
			t.Errorf("CopyFiles missing %s: %v", f, p.CopyFiles)
		}
	}
	// The CA certificate bundle is copied (resolved).
	if !contains(p.CopyTrees, "/etc/ssl/certs") {
		t.Errorf("CopyTrees missing /etc/ssl/certs: %v", p.CopyTrees)
	}
	// Home dot-dirs are copied (per-task, no crosstalk between tasks).
	for _, d := range []string{"/home/guest/.pi", "/home/guest/.tokens"} {
		if !contains(p.CopyTrees, d) {
			t.Errorf("CopyTrees missing %s: %v", d, p.CopyTrees)
		}
	}
	// Home dot-files are copied as resolved files, not trees (issue #201).
	if !contains(p.CopyFiles, "/home/guest/.report-on-signal.yaml") {
		t.Errorf("CopyFiles missing /home/guest/.report-on-signal.yaml: %v", p.CopyFiles)
	}
	if contains(p.CopyTrees, "/home/guest/.report-on-signal.yaml") {
		t.Errorf("CopyTrees must not carry a home file entry: %v", p.CopyTrees)
	}

	// Usrmerge symlinks.
	wantLinks := map[string]string{"bin": "usr/bin", "sbin": "usr/sbin", "lib": "usr/lib", "lib64": "usr/lib64"}
	if len(p.Symlinks) != len(wantLinks) {
		t.Fatalf("Symlinks = %v, want %d entries", p.Symlinks, len(wantLinks))
	}
	for _, l := range p.Symlinks {
		if wantLinks[l.New] != l.Old {
			t.Errorf("symlink %s -> %s, want %s", l.New, l.Old, wantLinks[l.New])
		}
	}
}

// TestBuildPlan_NonUSRmerged verifies the plan for a non-usr-merged host:
// the legacy /bin, /lib, /sbin, /lib64 directories are bind-mounted in
// addition to /usr, and no usrmerge symlinks are created.
func TestBuildPlan_NonUSRmerged(t *testing.T) {
	f := Facts{
		TaskDir:   "/home/guest/tasks/task-2-def456",
		HomeDir:   "/home/guest",
		PiRoot:    "/opt/pi",
		USRmerged: false,
		USRDirs:   []string{"/usr", "/bin", "/lib", "/sbin", "/lib64"},
		DevNodes:  []string{"null"},
		EtcFiles:  []string{"/etc/hosts"},
	}
	p, err := BuildPlan(f)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	if len(p.Symlinks) != 0 {
		t.Errorf("Symlinks = %v, want none on a non-usr-merged host", p.Symlinks)
	}
	if p.DropToUID != DropID {
		t.Errorf("DropToUID = %d, want %d", p.DropToUID, DropID)
	}
	for _, d := range []string{"/usr", "/bin", "/lib", "/sbin", "/lib64"} {
		found := false
		for _, m := range p.Mounts {
			if m.Path == d && m.Kind == MountBindRO {
				found = true
			}
		}
		if !found {
			t.Errorf("missing bind-ro mount for %s", d)
		}
	}
}

// TestBuildPlan_RequiresTaskDirAndPiRoot verifies the pure-function
// preconditions.
func TestBuildPlan_RequiresTaskDirAndPiRoot(t *testing.T) {
	if _, err := BuildPlan(Facts{PiRoot: "/usr"}); err == nil {
		t.Error("BuildPlan without a task dir should fail")
	}
	if _, err := BuildPlan(Facts{TaskDir: "/t"}); err == nil {
		t.Error("BuildPlan without a pi root should fail")
	}
}

// TestPlanMode pins the mode= field the journal carries. The README makes it
// a contract — a consumer of a task's outputs treats a range-nesting task's
// binaries as unaudited — so the strings are written out here rather than
// taken from the constants a rename would move along with the code.
func TestPlanMode(t *testing.T) {
	for _, tc := range []struct {
		plan Plan
		want string
	}{
		{Plan{}, "single"},
		{Plan{MapGuestRange: true}, "range-nesting"},
	} {
		if got := tc.plan.Mode(); got != tc.want {
			t.Errorf("Plan(mapGuestRange=%v).Mode() = %q, want %q", tc.plan.MapGuestRange, got, tc.want)
		}
	}
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}
