package guest

import _ "embed"

// ReportDoneTool is the name of the extension tool every guest session
// registers. A task counts as COMPLETED only when a call to this tool
// appears in the pi event stream before the run settles; a run that
// settles without it is recorded as INCOMPLETE. See issue #312.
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
