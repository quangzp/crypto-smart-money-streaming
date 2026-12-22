import { Navigate, Route, Routes } from "react-router-dom";

import Layout from "./components/Layout";
import Alerts from "./pages/Alerts";
import Exchanges from "./pages/Exchanges";
import Funds from "./pages/Funds";
import Lab from "./pages/Lab";
import MetricPage from "./pages/MetricPage";
import Summary from "./pages/Summary";
import Wallet from "./pages/Wallet";
import Whales from "./pages/Whales";

export default function App() {
  return (
    <Layout>
      <Routes>
        <Route path="/" element={<Navigate to="/asset/eth/summary" replace />} />
        <Route path="/asset/eth/summary" element={<Summary />} />
        <Route path="/asset/eth/metric/:id" element={<MetricPage />} />
        <Route path="/asset/eth/exchanges" element={<Exchanges />} />
        <Route path="/asset/eth/funds" element={<Funds />} />
        <Route path="/whales" element={<Whales />} />
        <Route path="/alerts" element={<Alerts />} />
        <Route path="/wallet" element={<Wallet />} />
        <Route path="/wallet/:address" element={<Wallet />} />
        <Route path="/lab" element={<Lab />} />
        <Route path="*" element={<Navigate to="/asset/eth/summary" replace />} />
      </Routes>
    </Layout>
  );
}
