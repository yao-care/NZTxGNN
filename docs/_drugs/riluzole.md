---
layout: default
title: Riluzole
parent: Model Prediction Only (L5)
nav_order: 405
evidence_level: L5
indication_count: 8
last_modified_at: 2026-11-24
monitor_inn: "RILUZOLE"
predicted_indications: ["bilateral parasagittal parieto-occipital polymicrogyria", "axial spondylometaphyseal dysplasia", "lower motor neuron syndrome with late-adult onset", "trichomegaly-retina pigmentary degeneration-dwarfism syndrome", "lethal arthrogryposis-anterior horn cell disease syndrome", "monomelic amyotrophy", "Mills syndrome", "autosomal dominant mitochondrial myopathy with exercise intolerance"]
description: "Riluzole: predicted new indication Bilateral parasagittal parieto-occipital polymicrogyria (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Riluzole
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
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

## Riluzole: Bilateral parasagittal parieto-occipital polymicrogyria
{: .text-alpha }

## One-Sentence Summary

Riluzole is a glutamate-modulating drug originally used to treat amyotrophic lateral sclerosis (ALS).
The TxGNN model predicts it may be effective for **bilateral parasagittal parieto-occipital polymicrogyria**, a rare cortical malformation,
but **no clinical trials and no publications** currently support this specific prediction, so it rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Bilateral parasagittal parieto-occipital polymicrogyria |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 (model prediction only) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of riluzole as: Sodium channel alpha subunit blocker ([ChEMBL CHEMBL744 (riluzole): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL744), CC BY-SA 3.0; accessed 2026-12-01.) Based on general knowledge, riluzole is thought to reduce glutamate-mediated excitotoxicity and block sodium channels. Reviews retrieved for ALS describe it as a drug thought to affect glutamate metabolism, which modestly prolongs survival in ALS.

Polymicrogyria is a cortical malformation often associated with neuronal hyperexcitability. Glutamate modulation and sodium-channel blockade could plausibly be relevant to that hyperexcitability. However, this link is speculative. No trials or literature were retrieved for this condition. The high score (0.9999) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. It should be treated as a hypothesis, not as evidence of benefit.

Among the other top-ranked predictions, several (for example lower motor neuron syndrome with late-adult onset, Mills syndrome, monomelic amyotrophy) are motor neuron disorders that are biologically closer to ALS. These also have no direct clinical evidence. The ALS-susceptibility and ALS type 22 entries fall within riluzole's existing indication, so they are not true repurposing candidates.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for the predicted indication.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 238732 | Rilutek | Riluzole | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-riluzole-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for riluzole. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Bioavailability (oral) Approximately 60% Dose Proportionality Linear over a dose range of 25 mg to 100 mg every 12 hours (1/2 to 2 times the recommended dosage) Food effect Information specific to TIGLUTIK AUC ↓ 9% and Cmax ↓ 55% (high fat meal) Time to peak plasma concentration (median) 0.8 hours Distribution Plasma Protein Binding 96% (Mainly to albumin and lipoproteins)" |
| Elimination | "Elimination half-life 12 hours (CV=35%) The high individual variability in the clearance of riluzole is potentially attributable to variability of CYP1A2. The clinical implications are not known." |
| Excretion | "Primary elimination pathways (% dose) Feces: 5% Urine: 90% (2% unchanged riluzole)" |

Source: [DailyMed: Tiglutik (riluzole) prescribing information, EDW PHARMA, INC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=75d68f19-4208-109e-e053-2991aa0ac857), label version 2026-07-27; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-riluzole-1 -->

<!-- review:begin nz-lsmpc-20261225-riluzole-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Rilutek, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Riluzole is indicated for the treatment of patients with amyotrophic lateral sclerosis (ALS ).

Source: [Rilutek — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/r/Rilutektab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 238732; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-riluzole-1 -->

## Safety Considerations

- **Contraindications / risk conditions (from knowledge-graph drug-disease links, not label text):** neutropenia, agranulocytosis, substance abuse/dependence, hyperbilirubinemia (including hereditary forms and Gilbert syndrome), interstitial lung disease, and drug-induced liver injury.
- **Drug Interactions:** 44 interactions were identified in total. Moderate-level interactions include obeticholic acid, naltrexone, deferasirox, osilodrostat, anagrelide, asparaginase, brentuximab vedotin, clofarabine, methotrexate and epirubicin. Minor-level interactions include omeprazole, caffeine, theophylline and aminophylline. Interactions with metformin, simvastatin, ranitidine, cyanocobalamin, salbutamol and ibuprofen are of unknown severity.
- **Liver:** A published modelling study reports that about 50% of ALS patients taking oral riluzole have ALT above the upper limit of normal, 8% above 3× ULN and 2% above 5× ULN.

Please refer to the package insert for full warnings. The Medsafe label text was not available for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score, with no trials or literature for this condition. The prediction does not currently justify further development investment.

<!-- review:begin nz-lic-20261031-riluzole-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The prediction is supported only by a model score, with no trials or literature for this condition. The only New Zealand licence is cancelled, and the mechanistic link is speculative." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-riluzole-1 -->

**To proceed, the following is needed:**
- Systematic literature and trial searches specific to polymicrogyria and riluzole, including preclinical epilepsy or cortical-excitability models
- Detailed mechanism of action data
- Medsafe package insert warnings and contraindications for a formal safety review
- Clarification of the availability of any current supply route
- Consideration of the closer motor neuron disease candidates (such as Mills syndrome and lower motor neuron syndrome), which have a more plausible rationale but also lack direct evidence

<!-- review:begin nz-lic-20261106-riluzole-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the cancelled New Zealand licence status and the availability of any current supply route" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-riluzole-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence is cancelled, and the mechanistic link is speculative" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "the cancelled New Zealand licence status and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Detailed mechanism of action data is not available for this drug in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-12-01; earlier version kept in the record) | [ChEMBL CHEMBL744 (riluzole): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL744) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Elimination, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Tiglutik (riluzole) prescribing information, EDW PHARMA, INC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=75d68f19-4208-109e-e053-2991aa0ac857) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Rilutek added as a quotation | Added a sourced section | [Rilutek — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/r/Rilutektab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

