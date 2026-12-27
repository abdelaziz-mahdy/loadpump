FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY main.go .
RUN CGO_ENABLED=0 go build -o /reference main.go

FROM alpine:3.25.0
COPY --from=build /reference /reference
CMD ["/reference"]
