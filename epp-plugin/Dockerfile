FROM mirror.gcr.io/library/golang:1.27.4 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/llm-serving-epp .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/llm-serving-epp /llm-serving-epp
ENTRYPOINT ["/llm-serving-epp"]
