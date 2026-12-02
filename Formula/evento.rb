class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.2.6"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.2.6/evento-v0.2.6-aarch64-apple-darwin.tar.gz"
      sha256 "fe1a6f6842472e2d579cf7ee44e160f5ab36bc265cab3db58f7f3cc36885c03d"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.2.6/evento-v0.2.6-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "91b0fd34736257e10d47f0c61dd55a023d99e93970eb481a69570216d9c670f4"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.2.6", shell_output("#{bin}/evento --version")
  end
end
