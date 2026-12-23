/**
 * What a tool's result adds to the output the tool already streamed into a background agent's output file.
 *
 * A tool that streams (bash) writes its output to the file while it runs; its result then repeats that
 * output, plus what only the end knows (an exit code, a note). Writing the whole result after the stream
 * showed every streamed line twice, in the agent's view and to the model reading the file. Returns the
 * result when nothing was streamed, what follows the streamed text when the result starts with it, and the
 * whole result when the two differ (a truncated or reformatted result).
 */
export function resultAfterStream(output: string, streamed: string | undefined): string {
  const head = streamed?.trim() ?? '';
  if (!head) return output;
  const body = output.trimStart();
  if (!body.startsWith(head)) return output;
  return body.slice(head.length).trim();
}

/** How much streamed text is kept per tool call for the comparison; a longer stream keeps its start. */
export const STREAMED_TEXT_CAP = 1024 * 1024;
