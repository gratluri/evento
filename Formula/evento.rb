class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.1"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.1/evento-v0.4.1-aarch64-apple-darwin.tar.gz"
      sha256 "031aeecafb7c2a480bdc323535948fd819ba6147904c45411f3bfae15f65bc9c"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.1/evento-v0.4.1-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "d993390c4b69bf194e89de22e16c2cc042a6b23ddaf9cc0f0523fa48043814e1"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.1", shell_output("#{bin}/evento --version")
  end
end
