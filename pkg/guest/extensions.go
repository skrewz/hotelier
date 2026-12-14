package guest

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	_ "embed"
)

// ReportDoneTool is the name of the extension tool every guest session
// registers. A run that settles without a call to it is recorded as
// INCOMPLETE (issue #312).
const ReportDoneTool = "report_done"

// reportDoneFileName is the file name the embedded extension script is
// written to, under the task's tmp directory (inside the task dir, so it
// is visible in the jail at <taskPath>/tmp where /task/tmp).
const reportDoneFileName = "report_done.js"

// reportDoneScript is the pi extension that registers the report_done
// tool. The guest writes it into each task's tmp directory and passes it
// to pi via --extension.
//
//go:embed extensions/report_done.js
var reportDoneScript []byte

// writeReportDoneExtension writes the embedded script into the task's tmp
// directory and returns the path the pi subprocess must read it from:
// taskPath is that same directory as the subprocess sees it, so a jail
// spawn gets <taskPath>/tmp/report_done.js while a host spawn gets the
// path just written. Both halves of that seam are composed here so they
// cannot drift.
//
// The written path is one a task checkout can alias: cloneRepo renames
// every top-level repo entry over anything that pre-exists, so a repository
// whose tree carries a tmp symlink, or a tmp directory holding a
// report_done.js symlink, would otherwise move this host-side write to a
// path of the repo author's choosing — outside the jail, in the guest
// daemon's own privileges. No component is followed, so such a checkout
// makes the write fail and the task fail rather than grant a host file
// create or truncate.
func writeReportDoneExtension(workDir, taskPath string) (string, error) {
	hostTmp := filepath.Join(workDir, taskTmpDirName)
	info, err := os.Lstat(hostTmp)
	if err != nil {
		return "", fmt.Errorf("inspect task tmp dir %s: %w", hostTmp, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("task tmp dir %s is not a directory", hostTmp)
	}

	hostPath := filepath.Join(hostTmp, reportDoneFileName)
	f, err := os.OpenFile(hostPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|syscall.O_NOFOLLOW, 0o644)
	if err != nil {
		return "", fmt.Errorf("open report_done extension %s: %w", hostPath, err)
	}
	defer f.Close()

	if _, err := f.Write(reportDoneScript); err != nil {
		return "", fmt.Errorf("write report_done extension %s: %w", hostPath, err)
	}
	return filepath.Join(taskPath, taskTmpDirName, reportDoneFileName), nil
}
