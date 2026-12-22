---
layout: default
title: Econazole Nitrate
parent: Model Prediction Only (L5)
nav_order: 194
evidence_level: L5
indication_count: 2
drugbank_id: DB01127
monitor_inn: "Econazole"
predicted_indications: ["ectothrix infectious disease", "endothrix infectious disease"]
last_modified_at: 2026-12-23
description: "Econazole Nitrate: predicted new indication Ectothrix infectious disease (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Econazole Nitrate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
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

## Econazole Nitrate: Ectothrix infectious disease
{: .text-alpha }

## One-Sentence Summary

Econazole nitrate is an imidazole antifungal, marketed in New Zealand as Pevaryl in a 1% cream and a 1% foaming solution.
The TxGNN model predicts it may be effective for **ectothrix infectious disease**, a fungal infection in which spores coat the outside of the hair shaft.
The data compiled for this report contain **no clinical trials and no publications** on this use, so it rests on the model prediction and general pharmacology.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Ectothrix infectious disease |
| TxGNN Prediction Score | 0.9997 |
| Evidence Level | L5 (model prediction only) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

The explanation below relies on general pharmacology. According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for econazole nitrate: "Ecoza topical foam is an azole antifungal. […] Econazole nitrate, an azole antifungal agent, inhibits fungal cytochrome P-450-mediated 14 alpha-lanosterol demethylase enzyme. This enzyme functions to convert lanosterol to ergosterol. The accumulation of 14 alpha-methyl sterols correlates with the subsequent loss of ergosterol in the fungal cell wall and may be responsible for the fungistatic activity of econazole." ([DailyMed: Ecoza (econazole nitrate) prescribing information, Resilia Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0bb5fa27-32ed-ed13-e063-6394a90a1577), label version 2023-12-04; accessed 2026-12-22.) Econazole blocks a fungal enzyme (lanosterol 14-alpha-demethylase, CYP51) needed to make ergosterol, a key part of the fungal cell membrane. It is active against dermatophytes, including *Microsporum* and *Trichophyton* species.

Ectothrix infection is a dermatophyte invasion of the hair shaft, typically seen in scalp ringworm (tinea capitis). The drug's target is therefore relevant to the organisms that cause it.

The main limitation is drug delivery. Econazole applied to the skin is unlikely to penetrate the hair follicle well enough to clear the infection, and systemic antifungals are the standard treatment. At most, a topical product might be an add-on, for example to reduce shedding of live spores. The data compiled for this report do not show this for econazole.

The model also predicts **endothrix infectious disease** (TxGNN score 0.9997, evidence level L5, Hold), in which the spores sit inside the hair shaft. Topical econazole is not expected to reach this site at adequate concentrations, so using it alone is mechanistically weak. Oral antifungal treatment is required.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2165953 | Pevaryl | Econazole nitrate | Crm 1% | Yes |
| 383872 | Pevaryl | Econazole nitrate | Foaming soln 1%, 10 ml sachets | No |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Econazole nitrate is marketed in New Zealand under the name Pevaryl, as a 1% cream and as a 1% foaming solution in 10 ml sachets.

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The antifungal activity is relevant, but no trials or publications in the compiled data support this use. The available topical forms are also unlikely to reach the infection in the hair well enough to treat it on their own.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, which are required before safety screening can start
- Detailed mechanism of action data, for example from DrugBank
- A targeted literature and trial registry search on econazole in tinea capitis, including use alongside oral antifungals
- Data on how well topical econazole penetrates the hair follicle and shaft
- A clearly defined role for the drug, such as an add-on to oral therapy to reduce spore shedding, before any study is designed

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-22 | "Detailed mechanism of action data were not available for this report, so the explanation below relies on general pharmacology" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ecoza (econazole nitrate) prescribing information, Resilia Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0bb5fa27-32ed-ed13-e063-6394a90a1577) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

