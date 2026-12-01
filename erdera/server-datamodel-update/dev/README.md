nix-shell molgenis-emx2-13.195.0-all.nix --run 'java -jar $EMX2_JAR'
nix-shell molgenis-emx2-13.243.2-all.nix --run 'java -jar $EMX2_JAR'

uv run run_emx2_dual_instance.py --keep-running