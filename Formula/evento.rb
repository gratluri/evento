class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.3.1"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.3.1/evento-v0.3.1-aarch64-apple-darwin.tar.gz"
      sha256 "f260aaadc6593079cfeaa5fa1aebaa1cac5701670773d64cc9da213dc7eeca28"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.3.1/evento-v0.3.1-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "2007a65630e711b74dbeb067515934905da2afc018827761d9b2ea4080f8b8b8"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.3.1", shell_output("#{bin}/evento --version")
  end
end
