class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.2.1"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.2.1/evento-v0.2.1-aarch64-apple-darwin.tar.gz"
      sha256 "0b9b6828ef41bae81f4ddb72477646a6536d67fc8c4007da6399fa21a647d916"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.2.1/evento-v0.2.1-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "ab132b52e7ff4e2d9686d12f585dede4827fa8dd01b59e2e7b079e274148b637"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.2.1", shell_output("#{bin}/evento --version")
  end
end
