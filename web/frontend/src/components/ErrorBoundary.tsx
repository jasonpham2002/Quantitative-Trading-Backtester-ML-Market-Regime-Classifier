import { Component, type ErrorInfo, type ReactNode } from "react";

interface ErrorBoundaryProps {
  children: ReactNode;
}

interface ErrorBoundaryState {
  hasError: boolean;
  message: string;
}

export class ErrorBoundary extends Component<ErrorBoundaryProps, ErrorBoundaryState> {
  state: ErrorBoundaryState = { hasError: false, message: "" };

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return {
      hasError: true,
      message: error?.message || "An unexpected rendering error occurred.",
    };
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    // Keep minimal diagnostic log without leaking secrets
    console.error("QuantBacktester UI ErrorBoundary caught:", error.message, info.componentStack);
  }

  private handleReset = () => {
    this.setState({ hasError: false, message: "" });
  };

  render() {
    if (this.state.hasError) {
      return (
        <div
          role="alert"
          style={{
            minHeight: "100vh",
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            padding: 24,
            background: "var(--bg-canvas, #0f172a)",
            color: "var(--text-primary, #e2e8f0)",
          }}
        >
          <div
            style={{
              maxWidth: 480,
              width: "100%",
              padding: 24,
              borderRadius: 10,
              border: "1px solid var(--border, rgba(148,163,184,0.25))",
              background: "var(--bg-panel, #1e293b)",
              display: "flex",
              flexDirection: "column",
              gap: 12,
            }}
          >
            <h2 style={{ margin: 0, fontSize: 18 }}>Something went wrong</h2>
            <p style={{ margin: 0, fontSize: 13, opacity: 0.85 }}>{this.state.message}</p>
            <div style={{ display: "flex", gap: 8 }}>
              <button type="button" className="btn-primary" onClick={this.handleReset}>
                Reset view
              </button>
              <button
                type="button"
                className="icon-btn"
                onClick={() => window.location.reload()}
              >
                Reload page
              </button>
            </div>
          </div>
        </div>
      );
    }
    return this.props.children;
  }
}
