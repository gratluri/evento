class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.2.0"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.2.0/evento-v0.2.0-aarch64-apple-darwin.tar.gz"
      sha256 "9fd52483b7bc2a5af7c1f722e17bf61a5e033f226960ea9a8aae8511658248b1"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.2.0/evento-v0.2.0-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "70378c8e3df1425bbeff85f8b88a8082ca3ddac0985c9581f8f8f0bb784b659b"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.2.0", shell_output("#{bin}/evento --version")
  end
end
