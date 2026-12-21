---
layout: default
title: Desmopressin Acetate
parent: Model Prediction Only (L5)
nav_order: 161
evidence_level: L5
indication_count: 6
drugbank_id: DB00035
monitor_inn: "Desmopressin"
predicted_indications: ["congenital prothrombin deficiency", "inherited thrombophilia", "Glanzmann thrombasthenia", "primary release disorder of platelets", "Scott syndrome", "flood factor deficiency"]
last_modified_at: 2026-12-22
description: "Desmopressin Acetate: predicted new indication Congenital prothrombin deficiency (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Desmopressin Acetate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **6** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Desmopressin Acetate: Congenital prothrombin deficiency
{: .text-alpha }

---

## One-Sentence Summary

Desmopressin Acetate is a synthetic analogue of vasopressin (antidiuretic hormone), clinically recognised for treating central diabetes insipidus, nocturnal enuresis, and coagulation disorders such as mild Haemophilia A and von Willebrand disease type 1.
This Evidence Pack contains **no TxGNN predicted indications**, so a formal repurposing evaluation cannot be completed at this stage.
A **Hold** decision is recommended until the minimum required data are collected.

---

## Quick Overview

| Item | Content |
|------|---------|
| Original Indication | Not recorded in the local data |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Predicted New Indication | Congenital prothrombin deficiency |
| TxGNN Prediction Score | 0.9970 |
| Evidence Level | Insufficient data — below L5 |
| Taiwan Market Status | Not marketed (Not marketed) |
| Number of Authorizations | 5 |
| Recommended Decision | **Hold** |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2603268 | Minirin Melt | Desmopressin | Wafer 120 mcg | Yes |
| 338192 | Minirin | Desmopressin acetate | Inj 4 mcg per ml, 1 ml | Yes |
| 2702916 | Desmopressin-PH&T | Desmopressin acetate | Nasal spray 10 mcg per dose, 6 ml | Yes |
| 492620 | Minirin | Desmopressin acetate | Tab 100 mcg | Yes |
| 492639 | Minirin | Desmopressin acetate | Tab 200 mcg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
This Evidence Pack returned zero TxGNN predicted indications, no original indication records, no mechanism of action, and no safety data — the minimum inputs required for a repurposing evaluation are absent.

**To proceed, the following is needed:**

- **TxGNN model output** — predicted indications with confidence scores must be generated before any evaluation can begin
- **Mechanism of action (MOA)** — DrugBank query returned 1 result but the data was not ingested into the Evidence Pack; re-run the extraction pipeline (DG002, severity: High)
- **Taiwan package insert warnings and contraindications** — TFDA 仿單 PDF must be parsed (DG001, severity: Blocking)
- **Drug-drug interaction (DDI) data** — current query returned `not_found`; cross-reference with international DDI databases (e.g., Lexicomp, Micromedex)
## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

