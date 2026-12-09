class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.5"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.5/evento-v0.4.5-aarch64-apple-darwin.tar.gz"
      sha256 "f6493bdd1312307d8f41a75ecc5c8412f279b8d9aace2a9d7c44fca3cc4b57a9"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.5/evento-v0.4.5-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "ab043dcf61e9411b690402a5163cd4bbe1d78b404e0eaa0fe8385ca11ed8a4a1"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.5", shell_output("#{bin}/evento --version")
  end
end
