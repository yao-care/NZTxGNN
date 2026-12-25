---
layout: default
title: Tetrabenazine
parent: Model Prediction Only (L5)
nav_order: 446
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "TETRABENAZINE"
predicted_indications: ["polycystic kidney disease 3 with or without polycystic liver disease", "renal-hepatic-pancreatic dysplasia", "Joubert syndrome with renal defect", "karyomegalic interstitial nephritis", "thoracic malformation", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis", "acute intermittent porphyria", "adult familial nephronophthisis-spastic quadriparesia syndrome", "atypical glycine encephalopathy", "congenital disorder of glycosylation with defective fucosylation"]
description: "Tetrabenazine: predicted new indication Polycystic kidney disease 3 with or without polycystic liver disease (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Tetrabenazine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Tetrabenazine: Polycystic kidney disease 3 with or without polycystic liver disease
{: .text-alpha }

## One-Sentence Summary

Tetrabenazine was originally used to treat Huntington disease and related movement disorders.
The TxGNN model predicts it may be effective for **polycystic kidney disease 3 with or without polycystic liver disease**,
but **no clinical trials and no relevant publications** currently support this prediction, so it rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Polycystic kidney disease 3 with or without polycystic liver disease |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for tetrabenazine: "The precise mechanism by which XENAZINE (tetrabenazine) exerts its anti-chorea effects is unknown but is believed to be related to its effect as a reversible depletor of monoamines (such as dopamine, serotonin, norepinephrine, and histamine) from nerve terminals. Tetrabenazine reversibly inhibits the human vesicular monoamine transporter type 2 (VMAT2) (K i ≈ 100 nM), resulting in decreased uptake of monoamines into synaptic vesicles and depletion of monoamine stores." ([DailyMed: Xenazine (tetrabenazine) prescribing information, Lundbeck Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ac768bab-8afa-4446-bc7f-caeeffec0cda), label version 2026-11-06; accessed 2026-11-19.) Tetrabenazine is generally known as a reversible VMAT2 inhibitor that depletes presynaptic monoamines in the central nervous system. This is why it is used for hyperkinetic movement disorders such as Huntington disease.

Polycystic kidney disease 3 with or without polycystic liver disease is a cyst-forming disorder linked to hepatocystin/PRKCSH-related pathways and cyst epithelial proliferation. No plausible mechanistic link between VMAT2 inhibition and this disease has been identified. The high score from the TxGNN model (deep learning) may reflect similarities the model learned between related diseases, not biological evidence.

The other top-ranked predictions show the same pattern. They include renal-hepatic-pancreatic dysplasia, Joubert syndrome with renal defect, karyomegalic interstitial nephritis and acute intermittent porphyria. Most are ciliopathies, metabolic disorders or malformation syndromes with no known connection to monoamine transport. These predictions should be treated as hypotheses only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for the top predicted indication.

(For reference, one publication was retrieved for the fifth-ranked prediction, thoracic malformation: [11293103](https://pubmed.ncbi.nlm.nih.gov/11293103/), 2001, case report, Revista de neurologia. It describes spasmodic torticollis coexisting with a vertebral hemangioma. It is only a tangential clinical association and does not show that tetrabenazine treats thoracic malformations.)

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2394383 | Motetis | Tetrabenazine | Tab 25 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-tetrabenazine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Motetis, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Movement disorders associated with organic central nervous system conditions, such as Huntington's chorea, hemiballismus and senile chorea. Tetrabenazine is also indicated for the treatment of moderate to severe tardive dyskinesia, which is disabling and/or socially embarrassing. The condition should be persistent despite withdrawal of antipsychotic therapy, or in cases where withdrawal of antipsychotic medication is not a realistic option; also, where the condition persists despite reduction in dosage of antipsychotic medication or switching to atypical antipsychotic medication.

Source: [Motetis — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/motetistab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2394383; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-tetrabenazine-1 -->

## Cytotoxicity

Not applicable. Tetrabenazine is not an antineoplastic drug, so this section is omitted.

<!-- review:begin nz-pk-20261224-tetrabenazine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for tetrabenazine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following oral administration of tetrabenazine, the extent of absorption is at least 75%. After single oral doses ranging from 12.5 to 50 mg, plasma concentrations of tetrabenazine are generally below the limit of detection because of the rapid and extensive hepatic metabolism of tetrabenazine by carbonyl reductase to the active metabolites α-HTBZ and β-HTBZ. α-HTBZ and β-HTBZ are metabolized principally by CYP2D6." |
| Distribution | "Results of PET-scan studies in humans show that radioactivity is rapidly distributed to the brain following intravenous injection of 11C-labeled tetrabenazine or α-HTBZ, with the highest binding in the striatum and lowest binding in the cortex. The in vitro protein binding of tetrabenazine, α-HTBZ, and β-HTBZ was examined in human plasma for concentrations ranging from 50 to 200 ng/mL." |
| Metabolism | "After oral administration in humans, at least 19 metabolites of tetrabenazine have been identified. α-HTBZ, β-HTBZ and 9-desmethyl-β-DHTBZ are the major circulating metabolites and are subsequently metabolized to sulfate or glucuronide conjugates. α-HTBZ and β-HTBZ are formed by carbonyl reductase that occurs mainly in the liver. α-HTBZ is O-dealkylated by CYP450 enzymes, principally CYP2D6, with some contribution of CYP1A2 to form 9-desmethyl-α-DHTBZ, a minor metabolite. β-HTBZ is O-dealkylated principally by CYP2D6 to form 9-desmethyl-β-DHTBZ." |
| Elimination | "After oral administration, tetrabenazine is extensively hepatically metabolized, and the metabolites are primarily renally eliminated. α-HTBZ, β-HTBZ and 9-desmethyl-β-DHTBZ have half-lives of 7 hours, 5 hours and 12 hours respectively. In a mass balance study in 6 healthy volunteers, approximately 75% of the dose was excreted in the urine, and fecal recovery accounted for approximately 7 to 16% of the dose." |

Source: [DailyMed: tetrabenazine prescribing information, Precision Dose Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=aca55884-1eb4-4a76-8c7f-96c782849337), label version 2023-08-31; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-tetrabenazine-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were identified in total. The Major-level ones among those listed include:
  - Bupropion
  - Dolasetron
  - Metoclopramide

  Many Moderate-level interactions were also listed, including famotidine, loperamide, morphine, clarithromycin, levofloxacin, palonosetron and several laxatives and bowel-preparation agents.
- **Knowledge-graph contraindication signals** (from the knowledge graph, not from label text):
  - Cardiac and blood pressure: long QT syndrome, torsades de pointes, orthostatic hypotension, hypotensive disorders, postural orthostatic tachycardia syndrome, multiple system atrophy
  - Neurological and movement: Parkinson disease and parkinsonian disorders, tardive dyskinesia, drug-induced akathisia
  - Psychiatric: anxiety disorder, neurotic disorder, dysthymic disorder
  - Hepatobiliary: liver disease, gallbladder disease
  - Endocrine: hyperprolactinemia and prolactin-producing pituitary tumours

Please refer to the package insert for official warnings and contraindications, as this information was not available for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score (L5). There are no clinical trials, no relevant literature and no plausible mechanistic link between VMAT2 inhibition and polycystic kidney disease.

<!-- review:begin nz-lic-20261031-tetrabenazine-1 -->

> **Review correction (2026-10-31)**: Originally stated: "There are no clinical trials, no relevant literature and no plausible mechanistic link between VMAT2 inhibition and polycystic kidney disease. The only New Zealand licence is cancelled, and the safety profile is not fully characterized." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-tetrabenazine-1 -->

**To proceed, the following is needed:**
- Mechanism of action data confirmed from DrugBank
- The Medsafe package insert, to establish official warnings and contraindications (safety screening cannot proceed without it)
- Preclinical or mechanistic evidence linking VMAT2 inhibition to cyst formation or ciliopathy pathways
- Clarification of available routes of administration
- A review of the cardiac (QT) and other contraindication signals against the intended patient population

<!-- review:begin nz-lic-20261106-tetrabenazine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the cancelled New Zealand licence and available routes of administration" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-tetrabenazine-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence is cancelled, and the safety profile is not fully characterized" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "the cancelled New Zealand licence and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Xenazine (tetrabenazine) prescribing information, Lundbeck Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ac768bab-8afa-4446-bc7f-caeeffec0cda) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: tetrabenazine prescribing information, Precision Dose Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=aca55884-1eb4-4a76-8c7f-96c782849337) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Motetis added as a quotation | Added a sourced section | [Motetis — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/motetistab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

