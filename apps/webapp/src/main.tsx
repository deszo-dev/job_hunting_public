import "@mantine/core/styles.css";
import { createTheme, MantineProvider } from "@mantine/core";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./App";

const theme = createTheme({
  primaryColor: "cyan",
  primaryShade: { dark: 4, light: 4 },
  autoContrast: true,
  defaultRadius: "md",
  focusRing: "auto",
  fontFamily: "'Segoe UI', system-ui, sans-serif",
  colors: {
    dark: [
      "#e7edf5",
      "#cbd5e1",
      "#a1afc2",
      "#7c8ca4",
      "#435166",
      "#2b384a",
      "#1d293a",
      "#151f2d",
      "#101824",
      "#0c131e",
    ],
  },
});
const client = new QueryClient({
  defaultOptions: { queries: { retry: false } },
});
const root = document.getElementById("root");
if (!root) throw new Error("Не найден корневой элемент");
createRoot(root).render(
  <StrictMode>
    <MantineProvider theme={theme} forceColorScheme="dark">
      <QueryClientProvider client={client}>
        <App />
      </QueryClientProvider>
    </MantineProvider>
  </StrictMode>,
);
