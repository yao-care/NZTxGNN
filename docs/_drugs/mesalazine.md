---
layout: default
title: Mesalazine
parent: Model Prediction Only (L5)
nav_order: 287
evidence_level: L5
indication_count: 6
last_modified_at: 2026-11-24
monitor_inn: "MESALAZINE"
predicted_indications: ["congenital hypotrichosis with juvenile macular dystrophy", "osteoarthritis", "rheumatoid arthritis", "seborrheic keratosis", "vulvar inverted follicular keratosis", "pseudoachondroplasia"]
description: "Mesalazine: predicted new indication Congenital hypotrichosis with juvenile macular dystrophy (evidence level L5). In New Zealand: 13 Pharmac Schedule items"
---

# Mesalazine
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

## Mesalazine: Congenital hypotrichosis with juvenile macular dystrophy
{: .text-alpha }

## One-Sentence Summary

Mesalazine (5-aminosalicylic acid, 5-ASA) was originally used to treat ulcerative colitis and other inflammatory bowel conditions.
The TxGNN model predicts it may be effective for **congenital hypotrichosis with juvenile macular dystrophy**, but **no clinical trials and no publications** currently support this prediction. It is a model output only, with no identifiable mechanistic rationale.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Congenital hypotrichosis with juvenile macular dystrophy |
| TxGNN Prediction Score | 0.9965 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (13 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 13 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for mesalazine: "The mechanism of action of mesalamine is not fully understood, but it appears to have a topical anti-inflammatory effect on the colonic epithelial cells. Mucosal production of arachidonic acid metabolites, both through the cyclooxygenase and lipoxygenase pathways, is increased in patients with ulcerative colitis, and it is possible that mesalamine diminishes inflammation by blocking cyclooxygenase and inhibiting prostaglandin production in the colon." ([DailyMed: Lialda (mesalamine) prescribing information, Takeda Pharmaceuticals America, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3098a080-be86-4265-9818-7fc4beab77b7), label version 2026-10-26; accessed 2026-11-19.) Based on known pharmacology, mesalazine is the active moiety of sulfasalazine and acts as a local anti-inflammatory agent in the gut. Its proposed actions include PPAR-gamma agonism, COX/lipoxygenase inhibition and NF-kB modulation. Its efficacy in ulcerative colitis is well established.

The predicted indication is a rare genetic disorder caused by CDH3 mutation, affecting hair follicle and retinal development. It has no plausible connection to mesalazine's anti-inflammatory action. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

Other predicted indications were also reviewed:

- **Rheumatoid arthritis** (score 0.9957, Evidence Level L4): the only indirect link is through sulfasalazine, an established DMARD. The antirheumatic effect is largely attributed to the sulfapyridine moiety, not 5-ASA, so efficacy cannot be extrapolated to mesalazine alone.
- **Osteoarthritis** (score 0.9963, L5): the link is plausible but weak, since low-grade inflammation is involved but mesalazine has poor systemic absorption.
- **Seborrheic keratosis, osteoarthritis susceptibility, vulvar inverted follicular keratosis and pseudoachondroplasia**: no supporting mechanism, trials or literature.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available for the top-ranked prediction.

For reference, the literature retrieved for the lower-ranked predictions is summarised below. None of it demonstrates clinical benefit of mesalazine in the predicted indications.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [38491514](https://pubmed.ncbi.nlm.nih.gov/38491514/) | 2024 | Computational analysis | J Transl Med | Transcriptomic target identification in osteoarthritis; hypothesis-generating only (osteoarthritis) |
| [7588084](https://pubmed.ncbi.nlm.nih.gov/7588084/) | 1995 | Review | Drugs | Sulfasalazine as a DMARD in rheumatoid arthritis; unclear whether the sulfapyridine or the mesalazine moiety is active (rheumatoid arthritis) |
| [7904547](https://pubmed.ncbi.nlm.nih.gov/7904547/) | 1993 | Review | Clin Pharmacokinet | Pharmacokinetics of slow-acting antirheumatic drugs, including sulfasalazine (rheumatoid arthritis) |
| [7781502](https://pubmed.ncbi.nlm.nih.gov/7781502/) | 1995 | Review | Dtsch Med Wochenschr | General review of mesalazine (rheumatoid arthritis) |
| [12235076](https://pubmed.ncbi.nlm.nih.gov/12235076/) | 2002 | Pharmacovigilance | Gut | Serious adverse reactions to sulphasalazine and mesalazine reported to the Committee on Safety of Medicines (rheumatoid arthritis) |
| [41443863](https://pubmed.ncbi.nlm.nih.gov/41443863/) | 2026 | Case report | Intern Med | 5-ASA-induced colitis in a rheumatoid arthritis patient without IBD (rheumatoid arthritis) |
| [31830393](https://pubmed.ncbi.nlm.nih.gov/31830393/) | 2019 | Case report | G Ital Nefrol | DRESS syndrome with acute renal failure after sulfasalazine and mesalazine in a rheumatoid arthritis patient |
| [36855206](https://pubmed.ncbi.nlm.nih.gov/36855206/) | 2023 | Case report | J Med Case Rep | Tofacitinib in IBD-associated arthritis; not about mesalazine (rheumatoid arthritis) |

---

## New Zealand Market Information

No approved indication text is available.

<!-- review:begin nz-lic-20261106-mesalazine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All 13 licences are valid. No approved indication text is available." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-mesalazine-1 -->

<!-- review:begin nz-lic-20261124b-mesalazine-1 -->

> **Review correction (2026-11-24)**: Originally stated: "Five representative entries:" Removed: this caption described the earlier table, which showed only some of the listings; the table under New Zealand Market Information now lists all Pharmac Schedule items collected for this page. The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261124b-mesalazine-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 715867 | Pentasa | Mesalazine | Enema 1 g per 100 ml | Yes |
| 2601354 | Pentasa | Mesalazine | Modified release granules, 1 g | Yes |
| 2111985 | Pentasa | Mesalazine | Suppos 1 g | Yes |
| 2536560 | Asacol | Mesalazine | Suppos 500 mg | Yes |
| 462543 | Asacol | Mesalazine | Suppos 500 mg | Yes |
| 2709325 | Asacol | Mesalazine | Tab 1,600 mg | Yes |
| 241113 | Asacol | Mesalazine | Tab 400 mg | Yes |
| 2536544 | Asacol | Mesalazine | Tab 400 mg | Yes |
| 2714523 | Octasa | Mesalazine | Tab 400 mg | Yes |
| 2470616 | Asacol | Mesalazine | Tab 800 mg | Yes |
| 2536552 | Asacol | Mesalazine | Tab 800 mg | Yes |
| 2676982 | Asacol S29 | Mesalazine | Tab 800 mg | Yes |
| 768618 | Pentasa | Mesalazine | Tab long-acting 500 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-mesalazine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for mesalazine (listed in the United States as mesalamine). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The total absorption of mesalamine from mesalamine delayed-release tablets 2.4 g or 4.8 g given once daily for 14 days to healthy subjects was found to be approximately 21% to 22% of the administered dose. Gamma-scintigraphy studies have shown that a single dose of mesalamine delayed-release tablets 1.2 g (one tablet) passed intact through the upper gastrointestinal tract of fasted healthy subjects." |
| Distribution | "Mesalamine is approximately 43% bound to plasma proteins at the concentration of 2.5 mcg/mL." |
| Excretion | "Excretion of mesalamine is mainly via the renal route following metabolism to N-acetyl-5-aminosalicylic acid (acetylation); however, there is also limited excretion of the parent drug in urine. Of the approximately 21% to 22% of the dose absorbed, less than 8% of the dose was excreted unchanged in the urine after 24 hours, compared with greater than 13% for N-acetyl-5-aminosalicylic acid." |

Source: [DailyMed: mesalamine prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=063ca661-1b5c-4941-a5b9-5dd0fa46b3d0), label version 2024-05-29; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-mesalazine-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were identified. Major-level interactions include **cidofovir** and **human botulinum neurotoxin A/B immune globulin**. Moderate-level interactions include NSAIDs (ketorolac, ibuprofen, celecoxib, bromfenac), nephrotoxic agents (acyclovir, amphotericin B and its formulations, amikacin, bacitracin, capreomycin, cisplatin), azathioprine, and sulfonylureas (acetohexamide, chlorpropamide).
- **Disease-level contraindication signals (from the knowledge graph, not label text)**: kidney disease, interstitial nephritis, lipoid nephrosis, pyoureter, liver disease, gallbladder disease, neutropenia, agranulocytosis, anaemia (including macrocytic anaemia), and pyloric stenosis.
- **Reported adverse reactions in the retrieved literature**: DRESS syndrome with acute renal failure and 5-ASA-induced colitis.

Package insert warnings and contraindications were not available in the compiled data. Please refer to the package insert for full safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The predicted indication has no clinical trials, no literature and no plausible mechanistic link to mesalazine, so the score of 0.9965 appears to be a model artifact. No other predicted indication has clinical evidence either (rheumatoid arthritis reaches only L4 and is confounded by sulfasalazine).

**To proceed, the following is needed:**
- Detailed mechanism of action data for mesalazine, plus any biological evidence connecting CDH3-related pathways to its pharmacology
- Preclinical or mechanistic studies for the predicted indication
- Medsafe package insert warnings and contraindications
- If a repurposing direction is pursued, consideration of better-supported candidates, such as rheumatoid arthritis, which would first require evidence specific to mesalazine rather than sulfasalazine

<!-- review:begin nz-lic-20261106-mesalazine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Medsafe package insert warnings and contraindications / Clarification of the regulatory status given that all 13 licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-mesalazine-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All 13 licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Clarification of the regulatory status given that all 13 licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available from the compiled data" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Lialda (mesalamine) prescribing information, Takeda Pharmaceuticals America, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3098a080-be86-4265-9818-7fc4beab77b7) |
| 2026-11-24 | Caption of the earlier table ("Five representative entries") removed | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: mesalamine prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=063ca661-1b5c-4941-a5b9-5dd0fa46b3d0) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

