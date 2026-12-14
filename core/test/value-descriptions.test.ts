import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  ENGINE_EVENT_DESCRIPTIONS, EXIT_REASON_DESCRIPTIONS, HOOK_CONFIG_TYPE_DESCRIPTIONS, INPUT_FORMAT_DESCRIPTIONS,
  MCP_TRANSPORT_DESCRIPTIONS, NOTIFICATION_CHANNEL_DESCRIPTIONS, OUTPUT_FORMAT_DESCRIPTIONS, PERMISSION_MODE_DESCRIPTIONS,
  SETTINGS_TIER_DESCRIPTIONS,
} from '../src/value-descriptions';
import { PERMISSION_MODES } from '../src/permission-modes';
import { ENGINE_EVENT_TYPES, EXIT_REASONS, INPUT_FORMATS, NOTIFICATION_CHANNELS, OUTPUT_FORMATS } from '../src/types';
import { MCP_TRANSPORTS } from '../src/mcp/client-mcp-elicitation-request';
import { HOOK_CONFIG_TYPES } from '../src/hooks-session-context';
import { SETTINGS_TIERS } from '../src/settings-guard-validate-managed-policy-values';

const cases: Array<[string, Record<string, string>, readonly string[]]> = [
  ['permission modes', PERMISSION_MODE_DESCRIPTIONS, PERMISSION_MODES],
  ['exit reasons', EXIT_REASON_DESCRIPTIONS, EXIT_REASONS],
  ['engine events', ENGINE_EVENT_DESCRIPTIONS, ENGINE_EVENT_TYPES],
  ['output formats', OUTPUT_FORMAT_DESCRIPTIONS, OUTPUT_FORMATS],
  ['input formats', INPUT_FORMAT_DESCRIPTIONS, INPUT_FORMATS],
  ['notification channels', NOTIFICATION_CHANNEL_DESCRIPTIONS, NOTIFICATION_CHANNELS],
  ['MCP transports', MCP_TRANSPORT_DESCRIPTIONS, MCP_TRANSPORTS],
  ['hook types', HOOK_CONFIG_TYPE_DESCRIPTIONS, HOOK_CONFIG_TYPES],
  ['settings layers', SETTINGS_TIER_DESCRIPTIONS, SETTINGS_TIERS],
];

describe('value descriptions', () => {
  for (const [what, descriptions, values] of cases) {
    it(`describe exactly the ${what}, each as a sentence`, () => {
      assert.deepEqual(Object.keys(descriptions).sort(), [...values].sort());
      for (const [v, d] of Object.entries(descriptions)) assert.match(d, /^[A-Z].{10,}\.$/, `${v}: ${d}`);
    });
  }
});
