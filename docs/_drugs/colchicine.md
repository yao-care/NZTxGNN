---
layout: default
title: Colchicine
parent: Model Prediction Only (L5)
nav_order: 117
evidence_level: L5
indication_count: 2
monitor_inn: "COLCHICINE"
predicted_indications: ["Plasmodium falciparum malaria", "dermatofibrosarcoma protuberans"]
last_modified_at: 2026-11-12
description: "Colchicine: predicted new indication Plasmodium falciparum malaria (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Colchicine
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

## Colchicine: Tubulin-binding anti-inflammatory agent → Plasmodium falciparum malaria
{: .text-alpha }

## One-Sentence Summary

Colchicine is a tubulin-binding agent that disrupts microtubule polymerization.
The TxGNN model predicts it may be relevant for **Plasmodium falciparum malaria**,
but no clinical trials and no publications that directly study colchicine in this disease are currently available, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Plasmodium falciparum malaria |
| TxGNN Prediction Score | 0.9960 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Detailed mechanism of action data is not formally recorded in the data compiled for this report. From general pharmacology, colchicine binds tubulin and disrupts microtubule polymerization. *Plasmodium falciparum* relies on microtubules for mitotic spindle formation and cell division, so a tubulin-targeting mechanism is biologically plausible.

However, this link is only theoretical. The two retrieved papers do not test colchicine as an antimalarial: one studies curcumin's effects on parasite microtubules, and the other studies expression of the parasite *pfmdr1* gene in mammalian cells in the context of chloroquine susceptibility. Because tubulin is highly conserved, colchicine's narrow therapeutic index and host toxicity make selective antiparasitic activity doubtful. The high score is a computational prediction only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [23505424](https://pubmed.ncbi.nlm.nih.gov/23505424/) | 2013 | In vitro / preclinical | PloS one | Curcumin (not colchicine) disrupts microtubules in *P. falciparum* |
| [7511206](https://pubmed.ncbi.nlm.nih.gov/7511206/) | 1994 | In vitro / preclinical | Molecular and cellular biology | Expression of parasite *pfmdr1* in mammalian cells increased chloroquine susceptibility; colchicine not tested as an antimalarial |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2200503 | Colgout | Colchicine | Tab 500 mcg | Yes |
| 2731576 | Colchicine Indoco | Colchicine | Tab 500 mcg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-colchicine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Colgout, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Treatment of acute gout. Colchicine should not be used unless NSAIDS are contraindicated, or have been used and found to lack efficacy or to have unacceptable side effects in the individual patient.

Source: [Colgout — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/Colgouttab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2200503; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-colchicine-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Antimitotic tubulin binder; not a conventional anticancer agent |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Please refer to the package insert; blood counts, liver and renal function are generally relevant |
| Handling Protection | Please refer to the package insert warnings and precautions |

<!-- review:begin nz-pk-20261224-colchicine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for colchicine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "In healthy adults, colchicine tablets are absorbed when given orally, reaching a mean C max of 2.5 ng/mL (range 1.1 to 4.4 ng/mL) in one to two hours (range 0.5 to 3 hours) after a single dose administered under fasting conditions." |
| Distribution | "The mean apparent volume of distribution in healthy young volunteers is approximately 5 to 8 L/kg. Colchicine binding to serum protein is low, 39 ± 5%, primarily to albumin regardless of concentration." |
| Metabolism | "Colchicine is demethylated to two primary metabolites, 2-O-demethylcolchicine and 3-O-demethylcolchicine (2- and 3-DMC, respectively) and one minor metabolite, 10-O-demethylcolchicine (also known as colchicine). In vitro studies using human liver microsomes have shown that CYP3A4 is involved in the metabolism of colchicine to 2- and 3-DMC." |
| Elimination/Excretion | "In healthy volunteers (n = 12), 40 to 65% of 1 mg orally administered colchicine was recovered unchanged in urine. Enterohepatic recirculation and biliary excretion are also postulated to play a role in colchicine elimination." |

Source: [DailyMed: colchicine prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0f69b9c6-8c00-45e2-b950-34dc5ae62352), label version 2025-07-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-colchicine-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were found in the interaction database. Major-level examples include aprepitant, clarithromycin, eliglustat, rolapitant, rosuvastatin, simvastatin, cobicistat and deferiprone. Moderate-level examples include metronidazole, cimetidine, eluxadoline, miconazole, tinidazole, deferasirox, fostamatinib, ticagrelor, chloroquine, benznidazole and disulfiram.

For other safety information (warnings and contraindications), please refer to the package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a very high model score but no direct clinical or laboratory study of colchicine in *P. falciparum* malaria. Colchicine's narrow therapeutic index and host toxicity further limit confidence, so the evidence level is L5.

**To proceed, the following is needed:**
- In vitro testing of colchicine against *P. falciparum*, including selectivity versus human cells
- Mechanism of action data for the drug
- Package insert warnings and contraindications from Medsafe
- A review of interaction risks, particularly with antimalarials such as chloroquine

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Elimination/Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: colchicine prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0f69b9c6-8c00-45e2-b950-34dc5ae62352) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Colgout added as a quotation | Added a sourced section | [Colgout — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/Colgouttab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

