import { createRoot } from "react-dom/client";
import { AccountGate } from "./AccountGate";
import { Dashboard } from "./Dashboard";
import "./style.css";

createRoot(document.getElementById("root")!).render(
  <AccountGate>
    <Dashboard />
  </AccountGate>,
);
