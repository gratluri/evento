class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.3.0"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.3.0/evento-v0.3.0-aarch64-apple-darwin.tar.gz"
      sha256 "a2994ea014a099722e0f8d2fb2b45ba90f959a18162d5576349717bb97604195"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.3.0/evento-v0.3.0-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "c1c6f02f5f450ecb35804fdceabe8acfe095dff28e48a36b6fe8d642fa056f59"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.3.0", shell_output("#{bin}/evento --version")
  end
end
