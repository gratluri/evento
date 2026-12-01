class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.2.2"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.2.2/evento-v0.2.2-aarch64-apple-darwin.tar.gz"
      sha256 "8dff7461fc76f4aadf06be6c78af9003b2535d628b2724b8e5a8b2ddd7b758f0"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.2.2/evento-v0.2.2-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "ff6b43b22bda20b01efca986d841d7a097f0789ba1cc275b192d6418a6ce65d3"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.2.2", shell_output("#{bin}/evento --version")
  end
end
