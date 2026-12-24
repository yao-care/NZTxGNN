---
layout: default
title: Econazole
parent: Model Prediction Only (L5)
nav_order: 171
drugbank_id: DB01127
evidence_level: L5
indication_count: 2
monitor_inn: "Econazole"
predicted_indications: ["ectothrix infectious disease", "endothrix infectious disease"]
last_modified_at: 2026-12-01
description: "Econazole: predicted new indication Ectothrix infectious disease (evidence level L5). Approved use: Tinea pedis, tinea corporis, tinea infection, cutaneous candidiasis…"
---

# Econazole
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

## Econazole: From Dermatophyte Skin Infections to Ectothrix Infectious Disease
{: .text-alpha }

## One-Sentence Summary

Econazole is an imidazole antifungal. It is used for skin fungal infections such as tinea pedis, tinea corporis and cutaneous candidiasis.
The TxGNN model predicts it may be useful for **ectothrix infectious disease** (a dermatophyte infection of the hair), but the data compiled for this report contain **0 clinical trials** and **0 publications** directly supporting this prediction, so it rests on model prediction alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Tinea pedis, tinea corporis, tinea infection, cutaneous candidiasis, pityriasis versicolor, dermatophytosis of groin and perianal area (relations recorded in the knowledge graph; the local licence records contain no indication text) |
| Predicted New Indication | Ectothrix infectious disease |
| TxGNN Prediction Score | 0.9997 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of approvals | 2 |
| Recommended Decision | Hold |

A second prediction, **endothrix infectious disease** (score 0.9997), is also in the data. It has the same evidence status (L5, no trials or literature) and the same Hold recommendation.

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for econazole: "Ecoza topical foam is an azole antifungal. […] Econazole nitrate, an azole antifungal agent, inhibits fungal cytochrome P-450-mediated 14 alpha-lanosterol demethylase enzyme. This enzyme functions to convert lanosterol to ergosterol. The accumulation of 14 alpha-methyl sterols correlates with the subsequent loss of ergosterol in the fungal cell wall and may be responsible for the fungistatic activity of econazole." ([DailyMed: Ecoza (econazole nitrate) prescribing information, Resilia Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0bb5fa27-32ed-ed13-e063-6394a90a1577), label version 2023-12-04; accessed 2026-11-19.) From general pharmacology, econazole is an imidazole antifungal that inhibits fungal lanosterol 14-alpha-demethylase (CYP51). This blocks ergosterol synthesis and damages the fungal cell membrane. This explanation comes from general knowledge, not from the supplied data.

In ectothrix infection, fungal spores form a sheath on the outside of the hair shaft. The usual causes are *Microsporum* and *Trichophyton* species. These dermatophytes belong to the same group as the organisms in econazole's recorded skin indications (tinea pedis, tinea corporis). The prediction is therefore best seen as an extension of an existing dermatophyte use, not a novel repurposing.

There are practical limits. Topical econazole penetrates the hair follicle poorly, and hair and scalp infections generally need oral antifungal therapy. The same limits apply to endothrix infection, where the fungus grows inside the hair shaft. The high TxGNN score is a computational prediction and not clinical evidence.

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

Neither carries an indication in the available records, so the uses listed above come from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. They are not confirmed as approved indications.

<!-- review:begin nz-lic-20261106-econazole-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both licences are valid single-ingredient products. Neither carries an indication in the available records, so the uses listed above come from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-econazole-1 -->

<!-- review:begin nz-pk-20261224-econazole-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for econazole (listed in the United States as econazole nitrate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "The systemic absorption of econazole nitrate topical foam, 1% following topical application was studied in one clinical trial in adults and one clinical study in pediatric subjects. In the adult trial, 19 subjects (male and female) with tinea pedis applied econazole nitrate topical foam, 1% once daily for 29 days. Subjects applied a mean daily amount of 2.4 g of econazole nitrate topical foam, 1% to soles, toes, interdigital spaces and tops of both feet up to the ankles. Blood samples were obtained on Day 29 at pre-dose and 1, 2, 4, 6, 8, and 12 hours after application." |

Source: [DailyMed: econazole nitrate prescribing information, Trifluent Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3eb40c94-f369-ce4b-e063-6294a90abed4), label version 2025-10-31; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-econazole-1 -->

## Safety Considerations

The pharmacology data list three recorded target interactions for econazole. They are molecular targets, not drug-drug interactions:
- **TRPM2** (human)
- **TRPV5** (human)
- **CYP8B1** (human): econazole binds to and inhibits this enzyme.

No contraindication relations are recorded in the knowledge graph. For warnings and contraindications, please refer to the package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a very high model score and a plausible link to econazole's known dermatophyte activity. However, no clinical trial or publication directly studies this disease (hence L5). Topical econazole is also unlikely to work alone on hair-shaft infections, and the package insert safety review is still outstanding.

**To proceed, the following is needed:**
- The Medsafe package insert, to confirm approved indications, warnings and contraindications
- Mechanism-of-action data from DrugBank
- Evidence on hair-follicle penetration and efficacy of topical econazole in ectothrix and endothrix infection
- Comparison with standard oral antifungal therapy for scalp and hair dermatophytosis, to decide whether a topical-only use is worthwhile, or whether it would only serve as an adjunct

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both licences are valid single-ingredient products" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data for econazole are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ecoza (econazole nitrate) prescribing information, Resilia Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0bb5fa27-32ed-ed13-e063-6394a90a1577) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: econazole nitrate prescribing information, Trifluent Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3eb40c94-f369-ce4b-e063-6294a90abed4) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

