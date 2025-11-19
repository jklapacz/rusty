{ pkgs, lib, config, inputs, ... }:

{
  env.GREET = "devenv environment ready!";

  scripts.hello.exec = ''
    echo $GREET
  '';

  enterShell = ''
    hello
  '';

  # Rust configuration
  languages.rust = {
    enable = true;
  };
}