/**
 * bash parser walks over sparse hand-built nodes, keyword-hidden commands behind
 * env assignments, redirection-target edges and the nested-substitution bound.
 * Nothing is executed: every command here is only parsed.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  analyzeCommandStructure, extractCommands, extractDeclaredAssignments, hasActualOperatorNodes, parseBashAST,
  getOutputRedirections, getPipeSegments,
} from '../src/tools/bash-parser';
import type { CommandNode } from '../src/tools/bash-parser';
import { scanOutputRedirections, TOO_DEEP_REDIRECTION } from '../src/tools/bash-parser-resolve-shell-word';

const node = (n: Partial<CommandNode> & { type: CommandNode['type'] }) => ({ raw: '', ...n }) as CommandNode;

describe('keyword-hidden commands behind assignments', () => {
  it('surfaces the command after env assignments in a then/do/brace body', () => {
    assert.ok(extractCommands(parseBashAST('if true; then FOO=1 nc evil 1; fi') as CommandNode).includes('nc'));
    assert.ok(extractCommands(parseBashAST('{ X=1 socat a b; }') as CommandNode).includes('socat'));
    assert.ok(extractCommands(parseBashAST('while true; do A=1 B=2 insmod m; done') as CommandNode).includes('insmod'));
  });
  it('a keyword followed only by assignments recovers nothing extra', () => {
    assert.deepEqual(extractCommands(node({ type: 'simple', command: 'then' })), ['then']);
    assert.deepEqual(extractCommands(node({ type: 'simple', command: 'do', args: ['A=1'] })), ['do']);
  });
});

describe('sparse nodes', () => {
  it('lists, pipelines and subshells without children or operators', () => {
    assert.deepEqual(extractCommands(node({ type: 'list' })), []);
    assert.deepEqual(extractCommands(node({ type: 'pipeline' })), []);
    assert.deepEqual(extractCommands(node({ type: 'subshell' })), []);
    assert.deepEqual(extractCommands(node({ type: 'list', children: [node({ type: 'simple', command: 'a' })] })), ['a']);
    assert.equal(hasActualOperatorNodes(node({ type: 'subshell' })), false);
  });
  it('declared assignments skip flags and invalid names and tolerate missing args', () => {
    const ast = node({ type: 'list', children: [
      node({ type: 'simple', command: 'export', args: ['-x', 'FOO=1', 'BAR', '1bad=2'] }),
      node({ type: 'simple', command: 'unset' }),
    ] });
    assert.deepEqual(extractDeclaredAssignments(ast).map((a) => a.variable), ['FOO', 'BAR']);
  });
  it('structure analysis of sparse list/pipeline nodes', () => {
    const list = analyzeCommandStructure('a; b', node({ type: 'list' }));
    assert.deepEqual(list.compoundStructure.segments, []);
    const pipe = analyzeCommandStructure('a | b', node({ type: 'pipeline' }));
    assert.deepEqual(pipe.compoundStructure.segments, []);
    const real = analyzeCommandStructure('a | b');
    assert.equal(real.compoundStructure.hasPipeline, true);
  });
});

describe('lexer and redirection edges', () => {
  it('trailing whitespace and an assignment-only command', () => {
    assert.equal((parseBashAST('echo a   ') as CommandNode).command, 'echo');
    const a = parseBashAST('FOO=1') as CommandNode;
    assert.ok(a && typeof a === 'object');
  });
  it('escaped targets and multi-digit descriptors', () => {
    assert.equal(scanOutputRedirections('echo x > a\\ b')[0].target, 'a b');
    assert.equal(scanOutputRedirections('echo x > a\\')[0].target, 'a');
    const fd = scanOutputRedirections('cmd 12>f')[0];
    assert.equal(fd.start, 4);
    const glued = scanOutputRedirections('x2>f')[0];
    assert.equal(glued.start, 2);
  });
  it('substitutions nested past the bound report an unreadable write', () => {
    let cmd = 'true';
    for (let i = 0; i < 70; i++) cmd = `echo "$(${cmd})"`;
    assert.ok(getOutputRedirections(cmd).some((r) => r.target === TOO_DEEP_REDIRECTION.target));
  });
  it('an empty command is one empty segment', () => {
    assert.deepEqual(getPipeSegments('   '), ['']);
  });
});
