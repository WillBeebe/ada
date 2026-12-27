// Package commitmentgraph contains the compiled Fari 5 neutral declaration for
// Ada's commitment execution graph (mater.graph/v1). Policy pins are passed as
// parameters so the declaration and its reducer artifacts remain independently
// hashed and contain no self-referential digests or task/swarm vocabulary.
//
//go:generate faric app -experimental-app -force -profile go -target go_lib -package commitmentgraph -o graph_gen.go graph.fari
package commitmentgraph
