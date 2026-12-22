// A word in a quoted argument is text, not a command. The persistence guard refused
// `echo "... log stopped at 115 lines"` as an `at` job and the PowerShell rules refused
// `git log --format='%h | %s'` as ForEach-Object, so a recorded scene spent four calls
// rephrasing a one-line summary. Real invocations, nested ones included, stay refused.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { validateBashSecurity, detectPersistenceCommands, detectPowerShellExecution } from '../src/tools/bash-security';
import { commandInvocations } from '../src/tools/bash-security-command-invocations';

describe('quoted prose is not a command', () => {
  const allowed = [
    'echo "Summary: observed 115 ticks; process still running=no (log stopped at 115 lines / 927 bytes)"',
    `printf '%s\\n' "log frozen at 115 lines"`,
    'git commit -m "Retry at 3 failures before giving up"',
    'git commit -m "Run the job at midnight instead of noon"',
    'echo stopped at 5',
    'echo "edit the schedule with crontab -e later"',
    "git log -2 --format='%h %an <%ae> | %s'",
    'cat /etc/crontab',
    'cat /etc/systemd/system/app.service',
  ];
  for (const cmd of allowed) {
    it(`allows ${cmd}`, () => {
      const r = validateBashSecurity(cmd);
      assert.equal(r.safe, true, `${cmd} → ${r.message}`);
    });
  }
});

describe('running at or crontab is still refused', () => {
  const blocked = [
    'at now + 1 minute', 'at 10:00', 'at -f job.sh now', 'sudo at now', 'sudo -u root at midnight',
    'nohup at -f job.sh noon', 'env X=1 at now', 'X=1 at teatime', '/usr/bin/at now', 'echo hi; at now',
    'echo cmd | at now', 'true && at 9am', '(at now)', '{ at now; }', 'if true; then at now; fi',
    'echo hi\nat now', 'bash -c "at now"', "sh -c 'echo x; at now'", "ssh host 'at now'", 'xargs -I{} at now',
    'crontab -e', 'crontab -r', 'crontab jobs.txt', 'sudo crontab -e', '/usr/bin/crontab jobs.txt',
    'echo "* * * * * x" | crontab -', "bash -c 'crontab -r'", 'crontab -l -e',
    'echo "* * * * * x" >> /etc/crontab', 'cat job >| /etc/cron.d/job', 'printf x > /etc/cron.d/job',
    'cat unit > /etc/systemd/system/x.service', 'echo x >| ~/.config/systemd/user/x.service',
  ];
  for (const cmd of blocked) {
    it(`refuses ${JSON.stringify(cmd)}`, () => {
      assert.equal(detectPersistenceCommands(cmd).blocked, true, cmd);
      assert.equal(validateBashSecurity(cmd).safe, false, cmd);
    });
  }

  it('still lets crontab list', () => {
    assert.equal(detectPersistenceCommands('crontab -l').blocked, false);
    assert.equal(detectPersistenceCommands('crontab -l -u root').blocked, false);
  });
});

describe('PowerShell rules apply to PowerShell', () => {
  it('reads | % as ForEach-Object only when pwsh or powershell runs the command', () => {
    assert.equal(detectPowerShellExecution("git log --format='%h | %s'").blocked, false);
    assert.equal(detectPowerShellExecution('pwsh -c "Get-Process | % Kill"').blocked, true);
    assert.equal(detectPowerShellExecution('powershell -Command "Get-Process | ForEach-Object Kill"').blocked, true);
  });

  it('applies them to every command when the session shell is PowerShell (AMI_DEFAULT_SHELL)', () => {
    const saved = process.env.AMI_DEFAULT_SHELL;
    process.env.AMI_DEFAULT_SHELL = 'powershell';
    try {
      assert.equal(detectPowerShellExecution('Get-Process | % Kill').blocked, true);
    } finally {
      if (saved === undefined) delete process.env.AMI_DEFAULT_SHELL; else process.env.AMI_DEFAULT_SHELL = saved;
    }
    assert.equal(detectPowerShellExecution('Get-Process | % Kill').blocked, false);
  });
});

describe('the refusal says what to do instead', () => {
  it('does not send the model from backticks to $(), which is refused as well', () => {
    const backtick = validateBashSecurity('echo `date`');
    assert.equal(backtick.safe, false);
    assert.doesNotMatch(backtick.message ?? '', /use \$\(\) instead/);
    assert.match(backtick.message ?? '', /run the inner command on its own/);
    const dollar = validateBashSecurity('s1=$(stat -c %s "$log"); echo "$s1"');
    assert.equal(dollar.safe, false);
    assert.match(dollar.message ?? '', /run the inner command on its own and use its output in the next command/);
  });
});

describe('commandInvocations', () => {
  it('returns the arguments of each place the program runs', () => {
    // A quoted string that starts with the program counts: it may be what sh -c or ssh runs.
    assert.deepEqual(commandInvocations('at now; echo "at 5" | sudo at -f x 9am', 'at'), ['now', '5', '-f x 9am']);
    assert.deepEqual(commandInvocations('echo "log stopped at 115 lines"', 'at'), []);
    assert.deepEqual(commandInvocations('at', 'at'), ['']);
    assert.deepEqual(commandInvocations('echo "unterminated at 5', 'at'), []);
  });

  it('searches a quoted string inside a quoted string', () => {
    assert.deepEqual(commandInvocations(`ssh host "bash -c 'at now'"`, 'at'), ['now']);
    assert.deepEqual(commandInvocations('echo "a \\"b\\" c"', 'at'), []);
  });
});
