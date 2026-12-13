package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

type rerankReq struct {
	Model       string   `json:"model"`
	Query       string   `json:"query"`
	Documents   []string `json:"documents"`
	Instruction string   `json:"instruction,omitempty"`
}

type rerankResp struct {
	Results []struct {
		Index          int     `json:"index"`
		RelevanceScore float64 `json:"relevance_score"`
	} `json:"results"`
}

func doRerank(client *http.Client, baseURL, apiKey string, req rerankReq) (rerankResp, time.Duration, string, error) {
	b, _ := json.Marshal(req)
	httpReq, err := http.NewRequest("POST", strings.TrimRight(baseURL, "/")+"/v1/rerank", bytes.NewReader(b))
	if err != nil {
		return rerankResp{}, 0, "", err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+apiKey)
	}
	t0 := time.Now()
	resp, err := client.Do(httpReq)
	dur := time.Since(t0)
	if err != nil {
		return rerankResp{}, dur, "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return rerankResp{}, dur, string(raw), fmt.Errorf("status %d: %s", resp.StatusCode, string(raw))
	}
	var out rerankResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return rerankResp{}, dur, string(raw), err
	}
	sort.Slice(out.Results, func(i, j int) bool { return out.Results[i].Index < out.Results[j].Index })
	return out, dur, string(raw), nil
}

func makeMnemoDocs(n int) []string {
	templates := []string{
		"Subject: Postmortem - Ceph latency spike during Meilisearch LMDB indexing. Measured p99 write latency rose from 4ms to 180ms when LMDB mmap saturated OSD IOPS. Decision: remove Meilisearch and consolidate onto Postgres 18 with pg_textsearch BM25 and binary-quantized pgvector.",
		"Subject: Weekly Homelab Newsletter #42 - Top 10 self-hosted AI tools you need to try this weekend! Click here to subscribe and get 20% off cloud GPU hosting.",
		"Subject: Re: Dentist appointment Tuesday 2pm. Hi Shedrach, confirming your cleaning appointment on Tuesday at 14:00 at Downtown Dental. Please reply CONFIRM.",
		"Subject: Brainstorm ideas for search stack. Maybe we could try Typesense or OpenSearch? Just throwing random thoughts out there before we do any real measurements.",
		"Subject: Invoice #88412 - CloudNativePG S3 Barman backup storage summary for November 2026. Total objects: 14,220, WAL archive healthy, RPO < 5 minutes.",
	}
	docs := make([]string, n)
	for i := 0; i < n; i++ {
		base := templates[i%len(templates)]
		// ~180-220 tokens per Mnemo-sized chunk
		docs[i] = fmt.Sprintf("[doc=%03d] %s Additional context: cluster talos-neo and talos-smith running CNPG 18.6 on ceph-rbd with OTel ClickHouse monitoring and LiteLLM routing to RTX Pro 6000.", i, base)
	}
	return docs
}

func main() {
	baseURL := os.Getenv("LITELLM_BASE_URL")
	if baseURL == "" {
		baseURL = "https://litellm.home.shdr.ch"
	}
	apiKey := os.Getenv("LITELLM_API_KEY")
	if apiKey == "" {
		log.Fatal("LITELLM_API_KEY must be set")
	}
	client := &http.Client{Timeout: 60 * time.Second}

	fmt.Println("=== M0 Gate 2: Live LiteLLM / llama-swap Model Probes ===")
	fmt.Printf("Endpoint: %s\n\n", baseURL)

	// 1. Cold vs Warm Rerank Curve (20, 40, 80, 120 Mnemo-sized chunks)
	fmt.Println("--- 1. aether/qwen3-reranker-4b Latency & Score Semantics ---")
	query := "why did we remove meilisearch and what replaced it"
	for i, n := range []int{20, 20, 40, 80, 120} {
		label := fmt.Sprintf("n=%d (warm)", n)
		if i == 0 {
			label = fmt.Sprintf("n=%d (first/potentially cold)", n)
		}
		docs := makeMnemoDocs(n)
		out, dur, _, err := doRerank(client, baseURL, apiKey, rerankReq{
			Model:     "aether/qwen3-reranker-4b",
			Query:     query,
			Documents: docs,
		})
		if err != nil {
			fmt.Printf("  %-28s ERROR (%dms): %v\n", label, dur.Milliseconds(), err)
			continue
		}
		minS, maxS := 1e9, -1e9
		for _, r := range out.Results {
			if r.RelevanceScore < minS {
				minS = r.RelevanceScore
			}
			if r.RelevanceScore > maxS {
				maxS = r.RelevanceScore
			}
		}
		// Doc 0 is postmortem, Doc 1 is newsletter, Doc 2 is dentist, Doc 3 is brainstorm
		fmt.Printf("  %-28s %5dms | score_range=[%.4f, %.4f] | d0(postmortem)=%.4f d1(promo)=%.4f d2(dentist)=%.4f d3(brainstorm)=%.4f\n",
			label, dur.Milliseconds(), minS, maxS,
			out.Results[0].RelevanceScore, out.Results[1].RelevanceScore, out.Results[2].RelevanceScore, out.Results[3].RelevanceScore)
	}

	// 2. Instruction Steering Reversal Test (separate field vs embedded in query)
	fmt.Println("\n--- 2. Instruction Steering Reversal Test (separate field vs query-prefixed) ---")
	pairDocs := []string{
		"Postmortem decision: we formally decided to remove Meilisearch after Ceph p99 latency hit 180ms and standardized on Postgres 18.",
		"Casual brainstorm notes: maybe someday we could compare Meilisearch, Typesense, or OpenSearch just for fun, no decision yet.",
	}
	// Test A: separate `instruction` JSON field (Astra warned llama.cpp /rerank ignores it)
	rA1, _, _, errA1 := doRerank(client, baseURL, apiKey, rerankReq{
		Model:       "aether/qwen3-reranker-4b",
		Query:       "search engine notes",
		Instruction: "Only prefer finalized engineering postmortem decisions with measured benchmarks; strongly penalize casual brainstorms.",
		Documents:   pairDocs,
	})
	rA2, _, _, errA2 := doRerank(client, baseURL, apiKey, rerankReq{
		Model:       "aether/qwen3-reranker-4b",
		Query:       "search engine notes",
		Instruction: "Only prefer casual early-stage brainstorm ideas; strongly penalize finalized postmortems.",
		Documents:   pairDocs,
	})
	if errA1 == nil && errA2 == nil {
		fmt.Printf("  Separate `instruction` field:\n")
		fmt.Printf("    Criteria=postmortem -> d0(postmortem)=%.4f, d1(brainstorm)=%.4f\n", rA1.Results[0].RelevanceScore, rA1.Results[1].RelevanceScore)
		fmt.Printf("    Criteria=brainstorm -> d0(postmortem)=%.4f, d1(brainstorm)=%.4f\n", rA2.Results[0].RelevanceScore, rA2.Results[1].RelevanceScore)
		if rA1.Results[0].RelevanceScore == rA2.Results[0].RelevanceScore && rA1.Results[1].RelevanceScore == rA2.Results[1].RelevanceScore {
			fmt.Println("    VERDICT: Separate `instruction` field is IGNORED by LiteLLM/llama-server /rerank (identical scores)!")
		} else {
			fmt.Println("    VERDICT: Separate `instruction` field CHANGED scores!")
		}
	}

	// Test B: Qwen3-Reranker canonical `<Instruct>: ...\n<Query>: ...` embedded inside `query`
	rB1, _, _, errB1 := doRerank(client, baseURL, apiKey, rerankReq{
		Model:     "aether/qwen3-reranker-4b",
		Query:     "Instruct: Only prefer finalized engineering postmortem decisions with measured benchmarks; strongly reject casual brainstorms.\nQuery: search engine notes",
		Documents: pairDocs,
	})
	rB2, _, _, errB2 := doRerank(client, baseURL, apiKey, rerankReq{
		Model:     "aether/qwen3-reranker-4b",
		Query:     "Instruct: Only prefer casual early-stage brainstorm ideas with no decision yet; strongly reject finalized postmortems.\nQuery: search engine notes",
		Documents: pairDocs,
	})
	if errB1 == nil && errB2 == nil {
		fmt.Printf("  Query-embedded `Instruct: ...\\nQuery: ...`:\n")
		fmt.Printf("    Criteria=postmortem -> d0(postmortem)=%.4f, d1(brainstorm)=%.4f\n", rB1.Results[0].RelevanceScore, rB1.Results[1].RelevanceScore)
		fmt.Printf("    Criteria=brainstorm -> d0(postmortem)=%.4f, d1(brainstorm)=%.4f\n", rB2.Results[0].RelevanceScore, rB2.Results[1].RelevanceScore)
		reversed := (rB1.Results[0].RelevanceScore > rB1.Results[1].RelevanceScore) && (rB2.Results[1].RelevanceScore > rB2.Results[0].RelevanceScore)
		fmt.Printf("    VERDICT: Ranking reversal achieved = %v\n", reversed)
	}

	// 3. Embedding latency check (aether/qwen3-embedding:0.6b)
	fmt.Println("\n--- 3. aether/qwen3-embedding:0.6b Latency & Dimensions ---")
	embBody, _ := json.Marshal(map[string]any{
		"model": "aether/qwen3-embedding:0.6b",
		"input": []string{"Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery: why did we remove meilisearch"},
	})
	eReq, _ := http.NewRequest("POST", strings.TrimRight(baseURL, "/")+"/v1/embeddings", bytes.NewReader(embBody))
	eReq.Header.Set("Content-Type", "application/json")
	eReq.Header.Set("Authorization", "Bearer "+apiKey)
	t0 := time.Now()
	eResp, err := client.Do(eReq)
	eDur := time.Since(t0)
	if err != nil {
		fmt.Printf("  ERROR: %v\n", err)
	} else {
		defer eResp.Body.Close()
		var parsed struct {
			Data []struct {
				Embedding []float64 `json:"embedding"`
			} `json:"data"`
		}
		raw, _ := io.ReadAll(eResp.Body)
		_ = json.Unmarshal(raw, &parsed)
		dims := 0
		if len(parsed.Data) > 0 {
			dims = len(parsed.Data[0].Embedding)
		}
		fmt.Printf("  status=%d latency=%dms dims=%d\n", eResp.StatusCode, eDur.Milliseconds(), dims)
	}

	// 4. Multimodal capability check: vision caption via pinned qwen3.8-flash-next
	fmt.Println("\n--- 4. Multimodal Capability Check (Vision LLM + llama-server image embedding) ---")
	// Tiny valid 1x1 red PNG base64
	tinyPNG := "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
	vBody, _ := json.Marshal(map[string]any{
		"model":      "aether/qwen3.8-flash-next",
		"max_tokens": 32,
		"messages": []map[string]any{
			{
				"role": "user",
				"content": []map[string]any{
					{"type": "text", "text": "Reply with one word: what color is this 1x1 pixel?"},
					{"type": "image_url", "image_url": map[string]string{"url": tinyPNG}},
				},
			},
		},
	})
	vReq, _ := http.NewRequest("POST", strings.TrimRight(baseURL, "/")+"/v1/chat/completions", bytes.NewReader(vBody))
	vReq.Header.Set("Content-Type", "application/json")
	vReq.Header.Set("Authorization", "Bearer "+apiKey)
	t1 := time.Now()
	vResp, err := client.Do(vReq)
	vDur := time.Since(t1)
	if err != nil {
		fmt.Printf("  Vision LLM probe ERROR: %v\n", err)
	} else {
		defer vResp.Body.Close()
		raw, _ := io.ReadAll(vResp.Body)
		fmt.Printf("  Pinned vision LLM (aether/qwen3.8-flash-next) status=%d latency=%dms body=%.180s\n", vResp.StatusCode, vDur.Milliseconds(), string(raw))
	}
}
