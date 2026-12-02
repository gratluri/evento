class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.2.3"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.2.3/evento-v0.2.3-aarch64-apple-darwin.tar.gz"
      sha256 "2a56167b6c79787874b29a66dddfb672a0c76c187f6ec152e6f02f5b0e6206fb"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.2.3/evento-v0.2.3-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "fd0d1fc307e1d865a7f7af596c312d6808b4b202fe007ed141b62b5235f5c1b9"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.2.3", shell_output("#{bin}/evento --version")
  end
end
