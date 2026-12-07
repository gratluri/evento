class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.3"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.3/evento-v0.4.3-aarch64-apple-darwin.tar.gz"
      sha256 "27aa9f1b9dc8b5abb6af1813a443ce59aa0b3fbbf4af0224c8fdd2b4a4b74bfd"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.3/evento-v0.4.3-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "9a0571735efb6236e3232ff889036fa9096c106245727197c7a114fd1f6d0d05"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.3", shell_output("#{bin}/evento --version")
  end
end
