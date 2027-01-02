/** Types for the parts of esm-build.mjs that TypeScript code imports. */
export declare const COMPILE_BATCH: number;
export declare function compileFiles<T extends { entryPoints?: string[] }>(
  entryPoints: string[],
  options: Record<string, unknown>,
  compile?: (options: T) => Promise<unknown>,
): Promise<void>;
