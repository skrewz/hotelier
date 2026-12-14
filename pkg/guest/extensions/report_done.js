// report_done — the structural exit point for hotelier guest sessions.
// Hotelier records a task COMPLETED only when this tool appears in the
// event stream; a run that settles without it is INCOMPLETE (issue #312).
//
// The guest embeds this file, writes it into each task's tmp directory and
// loads it with `pi --extension`.

import { Type } from "typebox";

export default function (pi) {
	pi.registerTool({
		name: "report_done",
		label: "Report done",
		description:
			"Declare the task finished and end this session. Call it once as your final action, only after every piece of requested work is complete and verified. Pi then shuts down once the run settles.",
		promptSnippet: "report_done - declare all task work finished and end the session",
		promptGuidelines: [
			"Call report_done as the final action of every task, once the requested work is complete. Do not end a reply with a summary alone: without a report_done call the task is recorded as INCOMPLETE.",
		],
		parameters: Type.Object({
			tool_calls: Type.Optional(Type.Number({ description: "Tally of tool calls made during the task" })),
			compactions: Type.Optional(Type.Number({ description: "Count of context compactions during the task" })),
		}),
		async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
			ctx.shutdown();
			const notes = [];
			if (params && params.tool_calls !== undefined) notes.push(`tool calls: ${params.tool_calls}`);
			if (params && params.compactions !== undefined) notes.push(`compactions: ${params.compactions}`);
			return {
				content: [
					{
						type: "text",
						text: notes.length > 0
							? `Completion reported (${notes.join(", ")}). Shutting down.`
							: "Completion reported. Shutting down.",
					},
				],
				// terminate keeps pi from spending one more LLM turn after
				// the agent declared itself finished, which is the final act
				// this tool exists to be.
				terminate: true,
				details: undefined,
			};
		},
	});
}
