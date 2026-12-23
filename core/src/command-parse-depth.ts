/**
 * How deep any recursive walk of a shell command may go (nested substitutions, subshells, control
 * structures). A leaf module with no imports, so the bash parser and the permission checks can both
 * read it without importing each other.
 */
export const MAX_COMMAND_PARSE_DEPTH = 10;
