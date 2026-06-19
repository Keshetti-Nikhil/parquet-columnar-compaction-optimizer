.PHONY: build test bench charts pdf clean
build: ; cargo build --release
test: ; cargo test --release
bench: ; cargo run --release -- 3000000 results
bench-fast: ; cargo run --release -- 400000 results
charts: ; python3 viz/render_charts.py results
pdf:
	cd docs/_report && pandoc research_report.md -o ../research_report.pdf \
	    --pdf-engine=typst --toc --toc-depth=2 --number-sections --resource-path=.:../..
clean: ; cargo clean; rm -rf results/figures
