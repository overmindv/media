package httpapi

import (
	"net/http"
	"net/url"
	"strconv"

	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
)

func (h *Handler) listFiles(w http.ResponseWriter, r *http.Request) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		h.writeError(w, apperror.New(apperror.ValidationError, "invalid file query", http.StatusBadRequest))

		return
	}
	if params.Has("cursor") {
		h.listFilesPage(w, r, params)

		return
	}
	limit, _ := strconv.Atoi(params.Get("limit"))
	offset, _ := strconv.Atoi(params.Get("offset"))
	result, err := h.service.ListFiles(r.Context(), actorFromRequest(r), params.Get("status"), limit, offset)
	h.respond(w, http.StatusOK, result, err)
}

func (h *Handler) listFilesPage(w http.ResponseWriter, r *http.Request, params url.Values) {
	if params.Has("offset") || len(params["cursor"]) != 1 || len(params["limit"]) > 1 || len(params["status"]) > 1 {
		h.writeError(w, apperror.New(apperror.ValidationError, "invalid file page parameters", http.StatusBadRequest))

		return
	}
	limit := domain.DefaultFilePageSize
	if params.Has("limit") {
		var err error
		limit, err = strconv.Atoi(params.Get("limit"))
		if err != nil || limit < 1 || limit > domain.MaxFilePageSize {
			h.writeError(w, apperror.New(apperror.ValidationError, "invalid file page limit", http.StatusBadRequest))

			return
		}
	}
	result, err := h.service.ListFilesPage(r.Context(), actorFromRequest(r), params.Get("status"), limit, params.Get("cursor"))
	h.respond(w, http.StatusOK, result, err)
}
