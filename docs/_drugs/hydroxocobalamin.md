---
layout: default
title: Hydroxocobalamin
parent: Model Prediction Only (L5)
nav_order: 226
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-24
monitor_inn: "HYDROXOCOBALAMIN"
predicted_indications: ["esophageal varices without bleeding", "esophageal varices with bleeding"]
description: "Hydroxocobalamin: predicted new indication Esophageal varices without bleeding (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Hydroxocobalamin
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

## Hydroxocobalamin: Esophageal varices without bleeding
{: .text-alpha }

## One-Sentence Summary

Hydroxocobalamin is a form of vitamin B12, originally used to treat vitamin B12 deficiency, pernicious anemia and cyanide poisoning.
The TxGNN model predicts it may be effective for **esophageal varices without bleeding**, but this is a computational prediction only, with **0 clinical trials** and **0 publications** supporting this direction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Esophageal varices without bleeding |
| TxGNN Prediction Score | 0.9923 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for hydroxocobalamin: "Cyanide is an extremely toxic poison. In the absence of rapid and adequate treatment, exposure to a high dose of cyanide can result in death within minutes due to the inhibition of cytochrome oxidase resulting in arrest of cellular respiration. […] Each hydroxocobalamin molecule can bind one cyanide ion by substituting it for the hydroxo ligand linked to the trivalent cobalt ion, to form cyanocobalamin, which is then excreted in the urine." ([DailyMed: Cyanokit (hydroxocobalamin) prescribing information, BTG INTERNATIONAL INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d56fcc8d-bd64-46ab-b0c0-2124bd745a6b), label version 2023-04-27; accessed 2026-11-19.) Based on known information, hydroxocobalamin is a form of vitamin B12 and also acts as a cyanide scavenger. Its efficacy in B12 deficiency and cyanide poisoning is established, but neither use has a known connection to portal hypertension or variceal pressure.

No established mechanistic link to esophageal varices has been identified. One speculative pathway is nitric oxide (NO) scavenging. Hydroxocobalamin binds NO and can raise blood pressure, while excess NO contributes to splanchnic vasodilation and portal hypertension in cirrhosis. This hypothesis is not supported by any data compiled for this report.

The very high score (0.9923) comes from the TxGNN model (deep learning) and should be interpreted cautiously. It may reflect similarities the model learned between related diseases, not biological evidence. The same score was given to the related indication "esophageal varices with bleeding" (0.9923), which suggests the model is predicting at the disease-class level rather than from indication-specific evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2637391 | Hydroxocobalamin Panpharma | Hydroxocobalamin | Inj 1 mg per ml, 1 ml ampoule | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-hydroxocobalamin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for hydroxocobalamin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "The volume of distribution at steady state (V ss ) for both free and total cobalamins-(III) showed no apparent relationship to dose. The V ss ranged from 280.7 to 349.5 L for free cobalamins-(III), and from 21.8 to 25.6 L for total cobalamins-(III)." |
| Elimination | "The mean total amount of cobalamins-(III) excreted in urine during the collection period of 72 hours was about 60% of a 5 g dose and about 50% of a 10 g dose of hydroxocobalamin. Overall, the total urinary excretion was calculated to be at least 60 to 70% of the administered dose." |
| Metabolism | "Hydroxocobalamin does not undergo metabolism." |
| Excretion | "Hydroxocobalamin is mainly excreted in urine. In cyanide poisoning victims, hydroxocobalamin binds to cyanide to form cyanocobalamin, which is mainly excreted in urine." |

Source: [DailyMed: Cyanokit (hydroxocobalamin) prescribing information, BTG INTERNATIONAL INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d56fcc8d-bd64-46ab-b0c0-2124bd745a6b), label version 2023-04-27; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-hydroxocobalamin-1 -->

<!-- review:begin nz-lsmpc-20261225-hydroxocobalamin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Hydroxocobalamin Panpharma, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Addisonian pernicious anaemia. Prophylaxis and treatment of other macrocytic anaemias associated with vitamin B12 deficiency. Tobacco amblyopia and Leber’s optic atrophy.

Source: [Hydroxocobalamin Panpharma — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/h/HydroxocobalaminPanpharmainj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2637391; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-hydroxocobalamin-1 -->

## Safety Considerations

- **Contraindications (knowledge-graph based, not from label text)**: Hypertensive disorder and hypertension are listed as contraindicated conditions. This is relevant to the speculative NO-scavenging mechanism, which could raise blood pressure.
- **Drug Interactions**: 32 potential interactions were identified in total. Those rated **Moderate** are arsenic trioxide, chloramphenicol, iodide I-131 and iodide I-123. Others, with unrated severity, include omeprazole, lansoprazole, simvastatin, loperamide, prednisolone, ranitidine, acetylsalicylic acid, budesonide, folic acid, valsartan, ramipril, lorazepam, citalopram, acetaminophen, mirtazapine and levothyroxine.
- **Bleeding variant**: In acute variceal hemorrhage, any agent that raises blood pressure could be harmful because of hemodynamic instability and rebleeding risk. Standard care (terlipressin or octreotide, antibiotics, endoscopic therapy) has no role for hydroxocobalamin.

Please refer to the package insert for further warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone (L5), with no clinical trials, no literature and no established mechanistic link. The only plausible hypothesis (NO scavenging) is speculative and raises a safety concern in patients with hypertension.

<!-- review:begin nz-lic-20261106-hydroxocobalamin-2 -->

> **Review correction (2026-11-06)**: Originally stated: "The only plausible hypothesis (NO scavenging) is speculative and raises a safety concern in patients with hypertension. The New Zealand authorization has also been cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-hydroxocobalamin-2 -->

**To proceed, the following is needed:**
- Mechanism of action data (e.g., from DrugBank) to support a mechanistic link analysis
- Package insert warnings and contraindications from Medsafe, which are required for safety screening
- Preclinical or mechanistic studies testing whether NO scavenging affects portal pressure
- Systematic literature and trial searches specific to hydroxocobalamin and portal hypertension or varices

<!-- review:begin nz-lic-20261031-hydroxocobalamin-1 -->

> **Review correction (2026-10-31)**: Originally stated: "Systematic literature and trial searches specific to hydroxocobalamin and portal hypertension or varices / Confirmation of a currently available formulation and route in New Zealand, since the only licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-hydroxocobalamin-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "Confirmation of a currently available formulation and route in New Zealand, since the only licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The New Zealand authorization has also been cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Cyanokit (hydroxocobalamin) prescribing information, BTG INTERNATIONAL INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d56fcc8d-bd64-46ab-b0c0-2124bd745a6b) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Cyanokit (hydroxocobalamin) prescribing information, BTG INTERNATIONAL INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d56fcc8d-bd64-46ab-b0c0-2124bd745a6b) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Hydroxocobalamin Panpharma added as a quotation | Added a sourced section | [Hydroxocobalamin Panpharma — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/h/HydroxocobalaminPanpharmainj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

