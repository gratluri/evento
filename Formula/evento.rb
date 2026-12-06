class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.0"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.0/evento-v0.4.0-aarch64-apple-darwin.tar.gz"
      sha256 "888345bc8a31013321211c57c2675c347ad66649e7c1815ea7aca2ad5ef3a7a9"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.0/evento-v0.4.0-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "6851500e66facbc343bd9beae23cc7fcd69c94522d940e91f00b74e289a6f80b"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.0", shell_output("#{bin}/evento --version")
  end
end
