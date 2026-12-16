# Open OV Interface

`open-ov-interface`

## Prerequisites

You need
`uv`: [https://docs.astral.sh/uv/getting-started/installation/](https://docs.astral.sh/uv/getting-started/installation/)

## Building

### Default

```console
uv run open-ov-interface --build
```

### Raspberry Pi or Slower/Smaller Systems

```console
uv run --env-file .env.pi open-ov-interface --build
```

## Running the API

```console
uv run open-ov-interface 
```

## Opening the Web View

```console
uv run open-ov-interface --web
```