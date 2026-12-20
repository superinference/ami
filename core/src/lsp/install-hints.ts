/**
 * Per-OS install commands for every built-in language server.
 *
 * Surfaced in the "command not found" diagnostic so a user — or an agent running
 * in an auto-allow mode — can install a missing server with one copy-paste step on
 * Linux, macOS or Windows. Every key of `DEFAULT_LSP_SERVERS` MUST have an entry
 * with all three platforms (gated by `test/lsp-install-hints.test.ts`).
 */
/** Platforms an install hint is written for. */
export const HINT_PLATFORMS = ['linux', 'darwin', 'win32'] as const;
export type HintPlatform = (typeof HINT_PLATFORMS)[number];

export interface LspInstallHint {
  linux: string[];
  darwin: string[];
  win32: string[];
}

const npm = (pkg: string): string => `npm install -g ${pkg}`;
const all = (...cmds: string[]): LspInstallHint => ({ linux: cmds, darwin: cmds, win32: cmds });

export const LSP_INSTALL_HINTS: Record<string, LspInstallHint> = {
  typescript: all(npm('typescript-language-server typescript')),
  python: all(npm('pyright'), 'pip install pyright'),
  go: {
    linux: ['go install golang.org/x/tools/gopls@latest'],
    darwin: ['brew install gopls', 'go install golang.org/x/tools/gopls@latest'],
    win32: ['go install golang.org/x/tools/gopls@latest'],
  },
  rust: {
    linux: ['rustup component add rust-analyzer'],
    darwin: ['rustup component add rust-analyzer', 'brew install rust-analyzer'],
    win32: ['rustup component add rust-analyzer'],
  },
  c: {
    linux: ['sudo apt install clangd', 'sudo dnf install clang-tools-extra', 'sudo pacman -S clang'],
    darwin: ['brew install llvm', 'xcode-select --install'],
    win32: ['winget install LLVM.LLVM', 'scoop install llvm'],
  },
  java: {
    linux: ['sudo snap install jdtls --classic'],
    darwin: ['brew install jdtls'],
    win32: ['Download https://download.eclipse.org/jdtls/snapshots/ and add its bin/ to PATH'],
  },
  kotlin: {
    linux: ['Download https://github.com/fwcd/kotlin-language-server/releases and add bin/ to PATH'],
    darwin: ['brew install kotlin-language-server'],
    win32: ['Download https://github.com/fwcd/kotlin-language-server/releases and add bin\\ to PATH'],
  },
  scala: all('cs install metals  (install Coursier first: https://get-coursier.io/docs/cli-installation)'),
  csharp: all('dotnet tool install --global csharp-ls'),
  ruby: all('gem install ruby-lsp'),
  php: all(npm('intelephense')),
  swift: {
    linux: ['Install the Swift toolchain (includes sourcekit-lsp): https://www.swift.org/install/linux/'],
    darwin: ['xcode-select --install'],
    win32: ['winget install Swift.Toolchain'],
  },
  dart: {
    linux: ['Install the Dart SDK (includes the language server): https://dart.dev/get-dart'],
    darwin: ['brew tap dart-lang/dart && brew install dart'],
    win32: ['choco install dart-sdk', 'winget install Google.DartSDK'],
  },
  lua: {
    linux: ['Download https://github.com/LuaLS/lua-language-server/releases and add bin/ to PATH'],
    darwin: ['brew install lua-language-server'],
    win32: ['winget install LuaLS.lua-language-server', 'scoop install lua-language-server'],
  },
  zig: {
    linux: ['Install zls: https://zigtools.org/zls/install/'],
    darwin: ['brew install zls'],
    win32: ['Install zls: https://zigtools.org/zls/install/', 'scoop install zls'],
  },
  elixir: {
    linux: ['Download https://github.com/elixir-lsp/elixir-ls/releases and add it to PATH'],
    darwin: ['brew install elixir-ls'],
    win32: ['Download https://github.com/elixir-lsp/elixir-ls/releases and add it to PATH'],
  },
  haskell: all('ghcup install hls'),
  ocaml: all('opam install ocaml-lsp-server'),
  bash: all(npm('bash-language-server')),
  yaml: all(npm('yaml-language-server')),
  json: all(npm('vscode-langservers-extracted')),
  html: all(npm('vscode-langservers-extracted')),
  css: all(npm('vscode-langservers-extracted')),
  toml: {
    linux: ['cargo install --locked taplo-cli'],
    darwin: ['brew install taplo'],
    win32: ['cargo install --locked taplo-cli'],
  },
  terraform: {
    linux: ['Install terraform-ls: https://developer.hashicorp.com/terraform/tutorials/terraform-ls'],
    darwin: ['brew install hashicorp/tap/terraform-ls'],
    win32: ['choco install terraform-ls', 'scoop install terraform-ls'],
  },
  dockerfile: all(npm('dockerfile-language-server-nodejs')),
  markdown: {
    linux: ['sudo snap install marksman'],
    darwin: ['brew install marksman'],
    win32: ['scoop install marksman'],
  },
};

/** The install-hint sentence for `language` on `platform`, or '' when none is known. */
function platformKey(platform: NodeJS.Platform): HintPlatform {
  return platform === 'win32' ? 'win32' : platform === 'darwin' ? 'darwin' : 'linux';
}

/** The commands a person can run to install `language`'s server on this OS (empty when none are known). */
export function installCommandsFor(language: string, platform: NodeJS.Platform = process.platform): readonly string[] {
  return LSP_INSTALL_HINTS[language]?.[platformKey(platform)] ?? [];
}

export function installHintFor(language: string, platform: NodeJS.Platform = process.platform): string {
  const cmds = installCommandsFor(language, platform);
  if (!cmds.length) return '';
  const key = platformKey(platform);
  const os = key === 'win32' ? 'Windows' : key === 'darwin' ? 'macOS' : 'Linux';
  return `Install (${os}): ${cmds.join('  |  ')}`;
}
