class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.2"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.2/evento-v0.4.2-aarch64-apple-darwin.tar.gz"
      sha256 "58c410a3e4b6975a0628ebbfbc7b66761ed68aacfcdd417c7c7661a59bd23722"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.2/evento-v0.4.2-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "9d649f20cb5f2f1107ae1d669287095b37bf9263c2cc360487de44aa9442f279"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.2", shell_output("#{bin}/evento --version")
  end
end
