package jail

// A range-mapped jail has the ids a nested container runtime needs
// (issue #236) but not the filesystem it needs, so `podman run` in a
// jailed task failed long before it reached an image (issue #310). This
// file is the whole of that missing shape: what to mount, what to create,
// what to write and which extra device node to bind — added to a plan
// only when MapGuestRange is set, so a guest that does not advertise the
// podman capability gets today's jail byte-for-byte.
//
// Each entry exists because a command inside the jail was observed
// without it:
//
//   - /sys/fs/cgroup: podman's cgroups.IsCgroup2UnifiedMode() is a
//     statfs("/sys/fs/cgroup") whose raw errno it returns, so without the
//     path every podman command — even `podman version` — dies with a bare
//     "no such file or directory". sysfs and cgroupfs can never be mounted
//     in a user namespace, so a tmpfs is not a shortcut here but the only
//     option; crun's detect_cgroup_mode() reads TMPFS_MAGIC there as
//     cgroup v1 and carries on.
//   - /run: the engine's runtime dir, its network-namespace files and its
//     runroot all live under it ("lstat /run/user: no such file or
//     directory" otherwise). A tmpfs, because /run holds nothing that must
//     outlive the task.
//   - the /var directories: a container store wants a real filesystem
//     (a tmpfs /var would put a ~300 MB store in RAM) and the engine
//     expects /var/tmp and /var/log to exist.
//   - /etc/containers: policy.json and registries.conf, copied like every
//     other /etc source (best effort — a host without them has podman
//     defaults under /usr, which is already in the jail).
//   - net/tun: pasta and slirp4netns open /dev/net/tun.

// nestedDirs are the writable directories a nested container runtime
// expects on the jail's own filesystem. The store stays there rather than
// under /run so it is on disk, and so removing the jail root removes it.
var nestedDirs = []string{"/var/lib/containers", "/var/tmp", "/var/log"}

// nestedContainersConf is the jail's engine config, written as a drop-in
// under /etc/containers/containers.conf.d rather than as the main
// containers.conf: containers.conf(5) reads the main file first and the
// drop-ins after it, later overriding earlier, so the jail wins on the two
// keys below while whatever else the guest hardened in its own
// containers.conf survives beside them. cgroups are disabled
// because the jail's command has no cgroup of its own to own (the tmpfs at
// /sys/fs/cgroup exists only to answer the statfs); netns is "none" because
// the jail creates no network namespace, so a container asking for "host"
// shares the guest's — and a guest has no packet filter of its own. An agent
// that wants a network asks for one on the command line, which overrides
// this file ([containers] netns is the key containers.conf documents as
// "mapped to the --network argument"; there is no network key there).
//
// "disabled" is a price worth naming: nested containers here are placed in
// no per-task cgroup, so their CPU and memory use is bounded only by the
// whole guest, and the ~300 MB graphroot sits on the guest's filesystem with
// no quota either. Giving a jail a real slice of its own is jail work that
// has not been done (issue #310), so nothing here should read as if the
// accounting existed.
const nestedContainersConf = `# Written by the hotelier jail for a range-mapped task (issue #310).
# This file belongs to the task: it disappears with the jail.
[containers]
cgroups = "disabled"
netns = "none"
`

// nestedStorageConf is the jail's storage config. The graphroot lives
// inside the jail so the task owns its own store and it goes away with the
// jail; overlay, because the vfs fallback costs about five times the disk
// per task (1.6 GB against 304 MB for a small image).
const nestedStorageConf = `# Written by the hotelier jail for a range-mapped task (issue #310).
[storage]
driver = "overlay"
graphroot = "/var/lib/containers/storage"
runroot = "/run/containers/storage"
`

// nestedContainersFiles are the jail's own engine and storage configs.
// The engine's rides in as a containers.conf.d drop-in so it overrides a
// host containers.conf without replacing it; storage.conf has no drop-in
// directory, so it is the jail's own file outright.
var nestedContainersFiles = []File{
	{Path: "/etc/containers/containers.conf.d/99-hotelier-jail.conf", Content: nestedContainersConf},
	{Path: "/etc/containers/storage.conf", Content: nestedStorageConf},
}

// addNestedRuntime extends a plan with the shape a nested container
// runtime needs (issue #310). Call it only for a range-mapped plan.
func addNestedRuntime(p *Plan, f Facts) {
	p.Mounts = append(p.Mounts,
		Mount{Kind: MountTmpfs, Path: "/sys/fs/cgroup"},
		Mount{Kind: MountTmpfs, Path: "/run"},
	)
	p.Dirs = append(p.Dirs, nestedDirs...)
	p.Files = append(p.Files, nestedContainersFiles...)
	if f.HasContainersDir {
		p.CopyTrees = append(p.CopyTrees, "/etc/containers")
	}
	if f.HasTunNode {
		// Unlike the base set this node is a nested path, so the jail child
		// has to create its parent before binding it (see setupDev).
		p.DevNodes = append(p.DevNodes, "net/tun")
	}
}
