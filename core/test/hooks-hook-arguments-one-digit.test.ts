import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { substituteHookArguments } from '../src/hooks-async-rewake-delivery-message';

describe('substituteHookArguments: $N is one digit', () => {
  it('replaces $0/$1 with tokens but keeps $20 and ID$1 as written', () => {
    assert.equal(substituteHookArguments('first=$0 second=$1 cost $20 ID$1', 'a b'), 'first=a second=b cost $20 ID$1');
  });
  it('reaches later tokens through $ARGUMENTS[N]', () => {
    assert.equal(substituteHookArguments('x=$ARGUMENTS[11] y=$11', 'a b c d e f g h i j k l'), 'x=l y=$11');
  });
});
