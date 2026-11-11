#! /bin/bash

set -e
mkdir -p build
latexmk -pdf -outdir=build MapReduce_Reimplementation_Empirical_Study.tex