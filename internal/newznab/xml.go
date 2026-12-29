package newznab

import (
	"encoding/xml"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/drondeseries/arr-nzb-proxy/internal/store"
)

type capsDoc struct {
	XMLName xml.Name `xml:"caps"`
	Server  struct {
		Title string `xml:"title,attr"`
		Type  string `xml:"type,attr,omitempty"`
	} `xml:"server"`
	Limits struct {
		Max     int `xml:"max,attr"`
		Default int `xml:"default,attr"`
	} `xml:"limits"`
	Searching struct {
		Search struct {
			Available       string `xml:"available,attr"`
			SupportedParams string `xml:"supportedParams,attr"`
		} `xml:"search"`
		TVSearch struct {
			Available       string `xml:"available,attr"`
			SupportedParams string `xml:"supportedParams,attr"`
		} `xml:"tv-search"`
		MovieSearch struct {
			Available       string `xml:"available,attr"`
			SupportedParams string `xml:"supportedParams,attr"`
		} `xml:"movie-search"`
	} `xml:"searching"`
	Categories struct {
		Category []capsCategory `xml:"category"`
	} `xml:"categories"`
}

type capsCategory struct {
	ID     int          `xml:"id,attr"`
	Name   string       `xml:"name,attr"`
	SubCat []capsSubCat `xml:"subcat,omitempty"`
}

type capsSubCat struct {
	ID   int    `xml:"id,attr"`
	Name string `xml:"name,attr"`
}

func writeCaps(w http.ResponseWriter, hasRadarr, hasSonarr bool) {
	var doc capsDoc
	doc.Server.Title = "arr-nzb-proxy"
	doc.Server.Type = "newznab"
	doc.Limits.Max = 1000
	doc.Limits.Default = 500

	doc.Searching.Search.Available = "yes"
	doc.Searching.Search.SupportedParams = "q"

	if hasSonarr {
		doc.Searching.TVSearch.Available = "yes"
		doc.Searching.TVSearch.SupportedParams = "q,tvdbid,tmdbid,imdbid,season,ep"
		doc.Categories.Category = append(doc.Categories.Category, capsCategory{
			ID:   5000,
			Name: "TV",
			SubCat: []capsSubCat{
				{ID: 5030, Name: "SD"},
				{ID: 5040, Name: "HD"},
				{ID: 5045, Name: "UHD"},
				{ID: 5070, Name: "Anime"},
			},
		})
	} else {
		doc.Searching.TVSearch.Available = "no"
	}

	if hasRadarr {
		doc.Searching.MovieSearch.Available = "yes"
		doc.Searching.MovieSearch.SupportedParams = "q,tmdbid,imdbid"
		doc.Categories.Category = append(doc.Categories.Category, capsCategory{
			ID:   2000,
			Name: "Movies",
			SubCat: []capsSubCat{
				{ID: 2030, Name: "SD"},
				{ID: 2040, Name: "HD"},
				{ID: 2045, Name: "UHD"},
				{ID: 2050, Name: "BluRay"},
			},
		})
	} else {
		doc.Searching.MovieSearch.Available = "no"
	}

	writeXML(w, http.StatusOK, doc)
}

type rssDoc struct {
	XMLName xml.Name   `xml:"rss"`
	Version string     `xml:"version,attr"`
	AtomNS  string     `xml:"xmlns:atom,attr"`
	NNZNS   string     `xml:"xmlns:newznab,attr"`
	Channel rssChannel `xml:"channel"`
}

type rssChannel struct {
	Title       string      `xml:"title"`
	Description string      `xml:"description"`
	Response    rssResponse `xml:"newznab:response"`
	Items       []rssItem   `xml:"item"`
}

type rssResponse struct {
	Offset int `xml:"offset,attr"`
	Total  int `xml:"total,attr"`
}

type rssItem struct {
	Title     string       `xml:"title"`
	GUID      rssGUID      `xml:"guid"`
	Link      string       `xml:"link"`
	PubDate   string       `xml:"pubDate"`
	Category  int          `xml:"category,omitempty"`
	Enclosure rssEnclosure `xml:"enclosure"`
	Attrs     []rssAttr    `xml:"newznab:attr"`
}

type rssGUID struct {
	IsPermaLink string `xml:"isPermaLink,attr"`
	Value       string `xml:",chardata"`
}

type rssEnclosure struct {
	URL    string `xml:"url,attr"`
	Length int64  `xml:"length,attr"`
	Type   string `xml:"type,attr"`
}

type rssAttr struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

type errorDoc struct {
	XMLName     xml.Name `xml:"error"`
	Code        int      `xml:"code,attr"`
	Description string   `xml:"description,attr"`
}

func writeError(w http.ResponseWriter, status, code int, desc string) {
	writeXML(w, status, errorDoc{Code: code, Description: desc})
}

func writeFeed(w http.ResponseWriter, baseURL, apiKey string, items []store.ReleaseToken, offset, total int) {
	doc := rssDoc{
		Version: "2.0",
		AtomNS:  "http://www.w3.org/2005/Atom",
		NNZNS:   "http://www.newznab.com/DTD/2010/feeds/attributes/",
		Channel: rssChannel{
			Title:       "arr-nzb-proxy",
			Description: "Newznab proxy backed by Sonarr and Radarr",
			Response:    rssResponse{Offset: offset, Total: total},
			Items:       make([]rssItem, 0, len(items)),
		},
	}

	for _, tok := range items {
		dlURL := buildDownloadURL(baseURL, tok.Token, apiKey)
		pubDate := tok.PubDate
		if pubDate.IsZero() {
			pubDate = tok.SeenAt
		}
		if pubDate.IsZero() {
			pubDate = time.Now().UTC()
		}
		pubStr := pubDate.UTC().Format(time.RFC1123Z)

		attrs := []rssAttr{
			{Name: "guid", Value: tok.Token},
		}
		if tok.Size > 0 {
			attrs = append(attrs, rssAttr{Name: "size", Value: strconv.FormatInt(tok.Size, 10)})
		}
		if tok.Category > 0 {
			attrs = append(attrs, rssAttr{Name: "category", Value: strconv.Itoa(tok.Category)})
		}
		if tok.IndexerName != "" {
			attrs = append(attrs, rssAttr{Name: "indexer", Value: truncateString(tok.IndexerName, 80)})
		}
		if tok.IndexerID > 0 {
			attrs = append(attrs, rssAttr{Name: "indexerid", Value: tok.Source + ":" + strconv.Itoa(tok.IndexerID)})
		}
		if tok.IMDB != "" {
			attrs = append(attrs, rssAttr{Name: "imdb", Value: strings.TrimPrefix(strings.ToLower(tok.IMDB), "tt")})
		}
		if tok.TMDB > 0 {
			attrs = append(attrs, rssAttr{Name: "tmdbid", Value: strconv.FormatInt(tok.TMDB, 10)})
		}
		if tok.TVDB > 0 {
			attrs = append(attrs, rssAttr{Name: "tvdbid", Value: strconv.FormatInt(tok.TVDB, 10)})
		}
		if tok.Season > 0 {
			attrs = append(attrs, rssAttr{Name: "season", Value: strconv.Itoa(tok.Season)})
		}
		if tok.Episode > 0 {
			attrs = append(attrs, rssAttr{Name: "episode", Value: strconv.Itoa(tok.Episode)})
		}
		if tok.Grabs > 0 {
			attrs = append(attrs, rssAttr{Name: "grabs", Value: strconv.Itoa(tok.Grabs)})
		}
		if tok.Password {
			attrs = append(attrs, rssAttr{Name: "password", Value: "1"})
		}
		attrs = append(attrs, rssAttr{Name: "usenetdate", Value: pubStr})

		doc.Channel.Items = append(doc.Channel.Items, rssItem{
			Title:     tok.Title,
			GUID:      rssGUID{IsPermaLink: "false", Value: tok.Token},
			Link:      dlURL,
			PubDate:   pubStr,
			Category:  tok.Category,
			Enclosure: rssEnclosure{URL: dlURL, Length: tok.Size, Type: "application/x-nzb"},
			Attrs:     attrs,
		})
	}

	writeXML(w, http.StatusOK, doc)
}

func buildDownloadURL(baseURL, token, apiKey string) string {
	q := url.Values{}
	q.Set("t", "get")
	q.Set("id", token)
	if apiKey != "" {
		q.Set("apikey", apiKey)
	}
	return strings.TrimRight(baseURL, "/") + "/api?" + q.Encode()
}

func writeXML(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(xml.Header))
	enc := xml.NewEncoder(w)
	_ = enc.Encode(payload)
}

func truncateString(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
