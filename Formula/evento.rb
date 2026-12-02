class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.2.4"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.2.4/evento-v0.2.4-aarch64-apple-darwin.tar.gz"
      sha256 "1c93556b900326abd7cdc8210a62f42fb6db2867d4c184830cef65dc1f1e5e4d"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.2.4/evento-v0.2.4-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "8155419f4a10a1e90259bb666952fc54fa707adea1830f6e5447f133a839efc3"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.2.4", shell_output("#{bin}/evento --version")
  end
end
