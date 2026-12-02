class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.2.5"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.2.5/evento-v0.2.5-aarch64-apple-darwin.tar.gz"
      sha256 "1ab797b66e312d136ba783c1bca8b409e3137ee1a5a4b80fe77ecf2bf6b981c7"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.2.5/evento-v0.2.5-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "7fe76068d8a62d2034e3459873cec4a0231f74da6e986661f526c156b2ae02ea"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.2.5", shell_output("#{bin}/evento --version")
  end
end
