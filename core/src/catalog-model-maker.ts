// Which maker a model comes from, read from the installed catalog — never from its name.
import { catalogRevision, installedModelFactRows, lookupInstalledModelFact } from './model-facts';

let providerMakers = new Map<string, string>();
let makerInIdHosts = new Set<string>();
let regionCache: { revision: number; regions: Map<string, Set<string>> } | null = null;

/**
 * Install the maker rules from the provider bridge: `makers` maps a catalog provider that
 * serves one maker's models to that maker (`vertex_ai-anthropic_models` → `anthropic`);
 * `makerInIdHosts` lists the catalog providers that serve several makers and name each
 * model `[region.]<maker>.<model>` (Bedrock), where the maker is read from the id.
 */
export function replaceCatalogModelMakers(makers: Record<string, string>, makerInIdHosts_: readonly string[]): void {
  providerMakers = new Map(Object.entries(makers).map(([k, v]) => [k.toLowerCase(), v.toLowerCase()]));
  makerInIdHosts = new Set(makerInIdHosts_.map((h) => h.toLowerCase()));
  // Regions are derived per host list: a new list invalidates them.
  regionCache = null;
}

const SEGMENT = /^[a-z][a-z0-9-]*$/i;

/**
 * Per multi-maker host, the id prefixes that are regions rather than makers, derived from
 * the catalog: `X` is a region when an id `X.Y.…` exists and `Y` also starts ids of its
 * own on that host (`us.anthropic.…` beside `anthropic.…`). `deepseek.v3.…` has no
 * `v3.…` ids beside it, so `deepseek` stays the maker.
 */
function hostRegions(host: string): Set<string> {
  const revision = catalogRevision();
  if (!regionCache || regionCache.revision !== revision) {
    const firsts = new Map<string, Set<string>>();
    const pairs = new Map<string, Array<[string, string]>>();
    for (const [id, row] of installedModelFactRows()) {
      const h = row.provider?.toLowerCase();
      if (!h || !makerInIdHosts.has(h)) continue;
      const parts = id.split('.');
      if (parts.length < 2 || !SEGMENT.test(parts[0]!)) continue;
      if (!firsts.has(h)) firsts.set(h, new Set());
      firsts.get(h)!.add(parts[0]!.toLowerCase());
      if (parts.length >= 3 && SEGMENT.test(parts[1]!)) {
        if (!pairs.has(h)) pairs.set(h, []);
        pairs.get(h)!.push([parts[0]!.toLowerCase(), parts[1]!.toLowerCase()]);
      }
    }
    const regions = new Map<string, Set<string>>();
    for (const [h, list] of pairs) {
      const f = firsts.get(h)!;
      regions.set(h, new Set(list.filter(([, second]) => f.has(second)).map(([first]) => first)));
    }
    regionCache = { revision, regions };
  }
  return regionCache.regions.get(host) ?? new Set();
}

/** `[region.]<maker>.<model>` on `host`: the maker segment, when the id has that shape. */
function makerSegment(host: string, id: string): string | undefined {
  const parts = id.toLowerCase().split('.');
  if (parts.length < 2 || !SEGMENT.test(parts[0]!)) return undefined;
  if (parts.length >= 3 && hostRegions(host).has(parts[0]!)) return SEGMENT.test(parts[1]!) ? parts[1] : undefined;
  return parts[0];
}

/**
 * The maker of `modelId` according to its catalog row, or `undefined` when the catalog
 * does not say (the model is not listed, or its host serves several makers without
 * naming them in the id). Callers then fall back to the configured provider.
 */
export function catalogModelMaker(modelId: string): string | undefined {
  if (!modelId) return undefined;
  const fact = lookupInstalledModelFact(modelId);
  const provider = fact?.provider?.toLowerCase();
  if (!provider) return undefined;
  const direct = providerMakers.get(provider);
  if (direct) return direct;
  if (makerInIdHosts.has(provider)) return makerSegment(provider, fact!.publishedId ?? modelId);
  return undefined;
}

/**
 * Whether `modelId` is a model from `maker`: its catalog row says so, or, for a model the
 * catalog cannot place, the session's configured provider is one of `providers`.
 */
function isModelFromMaker(modelId: string, maker: string, configuredProvider: string | undefined, providers: readonly string[]): boolean {
  const known = catalogModelMaker(modelId);
  if (known !== undefined) return known === maker;
  return configuredProvider !== undefined && providers.includes(configuredProvider);
}

/** An Anthropic model (native Messages API, Anthropic thinking and beta headers). */
export function isAnthropicMakerModel(modelId: string, configuredProvider?: string): boolean {
  return isModelFromMaker(modelId, 'anthropic', configuredProvider, ['anthropic', 'anthropic-vertex']);
}

/** A Google model (native generateContent API and Google thinking options). */
export function isGoogleMakerModel(modelId: string, configuredProvider?: string): boolean {
  return isModelFromMaker(modelId, 'google', configuredProvider, ['google', 'google-vertex']);
}
