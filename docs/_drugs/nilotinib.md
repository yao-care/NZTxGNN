---
layout: default
title: Nilotinib
parent: Model Prediction Only (L5)
nav_order: 321
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
monitor_inn: "NILOTINIB"
predicted_indications: ["dermatofibrosarcoma protuberans"]
description: "Nilotinib: predicted new indication Dermatofibrosarcoma protuberans (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Nilotinib
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Nilotinib: Dermatofibrosarcoma protuberans
{: .text-alpha }

## One-Sentence Summary

Nilotinib is a tyrosine kinase inhibitor originally used to treat BCR-ABL1-positive chronic myelogenous leukaemia.
The TxGNN model predicts it may be effective for **dermatofibrosarcoma protuberans (DFSP)**,
but at present there are **no registered clinical trials** and only **1 review article** supporting this direction, so the evidence is at the model-prediction and mechanism level.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Dermatofibrosarcoma protuberans |
| TxGNN Prediction Score | 0.9931 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for nilotinib: "Nilotinib is an inhibitor of the BCR-ABL kinase. Nilotinib binds to and stabilizes the inactive conformation of the kinase domain of ABL protein. In vitro, nilotinib inhibited BCR-ABL mediated proliferation of murine leukemic cell lines and human cell lines derived from patients with Ph+ CML." ([DailyMed: Cavhanza (nilotinib) prescribing information, Cycle Pharmaceuticals Ltd](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=98b197ea-bca4-427e-8737-97f70a3262bc), label version 2026-07-20; accessed 2026-11-19.) The following reasoning is therefore based on the known pharmacology of the drug rather than on supplied data. Nilotinib inhibits BCR-ABL1, which drives chronic myelogenous leukaemia, and it also inhibits PDGFR-alpha/beta and KIT.

DFSP is characterised by a COL1A1-PDGFB translocation. This produces a constitutively active PDGFB ligand that drives PDGFR-beta signalling. Blocking PDGFR signalling is therefore a biologically plausible way to act against this tumour. Imatinib, a related tyrosine kinase inhibitor with the same target activity, is the established targeted therapy for unresectable or metastatic DFSP. This supports the plausibility of nilotinib as a related PDGFR-inhibiting agent, and it is consistent with the high TxGNN score.

This remains an inference. No trial or clinical data on nilotinib in DFSP were supplied.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [29408302](https://pubmed.ncbi.nlm.nih.gov/29408302/) | 2018 | Review | Pharmacological Research | Review of small-molecule PDGFR inhibitors in neoplastic disorders, covering the role of PDGF/PDGFR signalling as a therapeutic target |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2468115 | Tasigna | Nilotinib | Cap 150 mg | Yes |
| 2439360 | Tasigna | Nilotinib | Cap 200 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-nilotinib-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Tasigna, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> TASIGNA is indicated for the:
> • treatment of adult patients with newly diagnosed Philadelphia chromosome positive chronic myeloid leukaemia (Ph+ CML) in chronic phase,
> • treatment of chronic phase and accelerated phase Philadelphia chromosome positive chronic myelogenous leukaemia (CML) in adult patients resistant to or intolerant to at least one prior therapy including imatinib.

Source: [Tasigna — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Tasignacap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2439360; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-nilotinib-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Targeted therapy (tyrosine kinase inhibitor) |
| Myelosuppression Risk | Medium. The knowledge graph lists neutropenia, thrombocytopenia, anaemia and agranulocytosis among its contraindication-related conditions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | CBC with differential, liver function, electrolytes (including potassium), blood glucose, ECG for QT interval |
| Handling Protection | Please refer to the package insert warnings and precautions |

<!-- review:begin nz-pk-20261224-nilotinib-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for nilotinib. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Relative bioavailability of nilotinib capsule is approximately 50%, as compared to an oral drink solution (pH of 1.2 to 1.3). Peak concentrations of nilotinib are reached 3 hours after oral administration." |
| Distribution | "The blood-to-serum ratio of nilotinib is 0.68. Serum protein binding is approximately 98%." |
| Elimination | "The mean (CV%) apparent elimination half-life is estimated to be approximately 17 hours (69%) and the mean (CV%) apparent clearance approximates 29 L/h (61%)." |
| Metabolism | "Nilotinib is primarily metabolized via CYP3A4-mediated oxidation and to a minor extent by CYP2C8. Nilotinib is the main circulating component in the serum." |
| Excretion | "After a single dose of radiolabeled nilotinib, more than 90% of the administered dose was eliminated within 7 days: 93% of the dose in feces. Parent drug accounted for 69% of the dose." |

Source: [DailyMed: nilotinib prescribing information, Camber Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=86dc5507-ae0a-43d2-8d5e-5b0568ce9c5e), label version 2025-11-20; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-nilotinib-1 -->

## Safety Considerations

- **Conditions flagged in the knowledge graph (not label text):**
  - Cardiovascular: long QT syndrome (including familial), torsades de pointes, hypertension
  - Hepatic and biliary: liver disease, gallbladder disease, hyperbilirubinaemia (including Gilbert syndrome), pancreatitis
  - Haematological: thrombocytopenia, neutropenia, agranulocytosis, anaemia
  - Metabolic and electrolyte: hyperglycaemia, diabetes mellitus, diabetic ketoacidosis, potassium deficiency, hypercalcaemia, nephrocalcinosis, phosphorus metabolism disorders, hypophosphataemia
- **Drug Interactions:** 100 interactions were identified. Examples of the **Major** level include:
  - Dexamethasone
  - Clarithromycin
  - Picosulfuric acid
  - Polyethylene glycol (3350 with electrolytes)

  **Moderate** examples include acid-suppressing drugs (famotidine, ranitidine, rabeprazole, omeprazole, cimetidine), corticosteroids (hydrocortisone, triamcinolone, betamethasone, budesonide), pioglitazone, loperamide, bupropion, aprepitant, bisacodyl and saxagliptin.

Package insert warnings and contraindications were not available for this report. Please refer to the package insert for authoritative safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only support is a high model score, a plausible PDGFR-based mechanism and one general review, with no clinical trials. The package insert safety data needed for safety screening is missing.

<!-- review:begin nz-lic-20261106-nilotinib-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both New Zealand licences are cancelled, and the package insert safety data needed for safety screening is missing." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-nilotinib-1 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, which block safety screening
- Mechanism of action data from DrugBank
- Targeted literature on nilotinib in DFSP, including case series or trials, and comparison with imatinib
- Clarification of whether any nilotinib product is currently available in New Zealand
- A cardiac (QT) and metabolic safety monitoring plan, given the knowledge-graph contraindication signals and the Major drug interactions

<!-- review:begin nz-lic-20261106-nilotinib-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the reason for the licence cancellations and whether any nilotinib product is currently available in New Zealand" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-nilotinib-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both New Zealand licences are cancelled, and t" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "the reason for the licence cancellations and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data for nilotinib is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Cavhanza (nilotinib) prescribing information, Cycle Pharmaceuticals Ltd](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=98b197ea-bca4-427e-8737-97f70a3262bc) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: nilotinib prescribing information, Camber Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=86dc5507-ae0a-43d2-8d5e-5b0568ce9c5e) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Tasigna added as a quotation | Added a sourced section | [Tasigna — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Tasignacap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

