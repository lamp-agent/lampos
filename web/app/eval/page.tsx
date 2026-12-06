import type { Metadata } from "next";
import { Inspector } from "./Inspector";
import "./eval.css";

export const metadata: Metadata = { title: "Evaluation inspector · LampOS" };

export default function Evaluations() { return <Inspector/>; }
