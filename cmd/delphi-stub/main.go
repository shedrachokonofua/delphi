package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"

	"github.com/shedrachokonofua/delphi/internal/api"
)

// makeProgenitorSafe30 rewrites Huma's ambiguous "default" application/problem+json response
// into explicit 4XX/5XX responses on the 3.0.3 downgrade so Rust progenitor (and Go/TS/Python/Elixir)
// all generate cleanly from the exact same spec.
func makeProgenitorSafe30(raw []byte) ([]byte, error) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if paths, ok := doc["paths"].(map[string]any); ok {
		for _, pv := range paths {
			pm, ok := pv.(map[string]any)
			if !ok {
				continue
			}
			for _, ov := range pm {
				om, ok := ov.(map[string]any)
				if !ok {
					continue
				}
				resps, ok := om["responses"].(map[string]any)
				if !ok {
					continue
				}
				if def, hasDef := resps["default"].(map[string]any); hasDef {
					delete(resps, "default")
					if content, ok := def["content"].(map[string]any); ok {
						if prob, ok := content["application/problem+json"]; ok {
							delete(content, "application/problem+json")
							content["application/json"] = prob
						}
					}
					resps["4XX"] = def
					resps["5XX"] = def
				}
			}
		}
	}
	return json.MarshalIndent(doc, "", "  ")
}

func main() {
	dump30 := flag.String("dump-openapi-30", "", "Write downgraded OpenAPI 3.0.3 JSON to path and exit")
	dump31 := flag.String("dump-openapi-31", "", "Write OpenAPI 3.1 JSON to path and exit")
	addr := flag.String("addr", "127.0.0.1:18080", "Listen address when serving HTTP")
	flag.Parse()

	handler, humaAPI := api.NewContractAPI()

	if *dump30 != "" || *dump31 != "" {
		if *dump30 != "" {
			b, err := humaAPI.OpenAPI().Downgrade()
			if err != nil {
				log.Fatalf("downgrade openapi 3.0.3: %v", err)
			}
			b, err = makeProgenitorSafe30(b)
			if err != nil {
				log.Fatalf("normalize openapi 3.0.3: %v", err)
			}
			if err := os.WriteFile(*dump30, b, 0o644); err != nil {
				log.Fatalf("write %s: %v", *dump30, err)
			}
			fmt.Printf("wrote %s (%d bytes)\n", *dump30, len(b))
		}
		if *dump31 != "" {
			b, err := humaAPI.OpenAPI().MarshalJSON()
			if err != nil {
				log.Fatalf("marshal openapi 3.1: %v", err)
			}
			if err := os.WriteFile(*dump31, b, 0o644); err != nil {
				log.Fatalf("write %s: %v", *dump31, err)
			}
			fmt.Printf("wrote %s (%d bytes)\n", *dump31, len(b))
		}
		return
	}

	log.Printf("delphi M0 contract stub listening on %s", *addr)
	if err := http.ListenAndServe(*addr, handler); err != nil {
		log.Fatalf("listen: %v", err)
	}
}
