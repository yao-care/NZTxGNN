---
layout: default
title: Buprenorphine
parent: Model Prediction Only (L5)
nav_order: 74
evidence_level: L5
indication_count: 6
monitor_inn: "buprenorphine"
predicted_indications: ["acute intermittent porphyria", "lingual-facial-buccal dyskinesia", "chronic tic disorder", "continuous spikes and waves during sleep", "benign shuddering attacks", "extrapyramidal and movement disease"]
last_modified_at: 2026-11-19
description: "Buprenorphine: predicted new indication acute intermittent porphyria (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Buprenorphine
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

## Buprenorphine: mu-opioid partial agonist → acute intermittent porphyria
{: .text-alpha }

## One-Sentence Summary

Buprenorphine is an opioid partial agonist, supplied in New Zealand as a sublingual combination tablet with naloxone.
The TxGNN model predicts it may be relevant to **acute intermittent porphyria**, but the data compiled for this report contain **0 clinical trials** and only **1 publication**, a 1993 case report on anaesthetic management that does not test treatment of the disease.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | acute intermittent porphyria |
| TxGNN Prediction Score | 0.9941 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for buprenorphine: "SUBLOCADE Injection contains buprenorphine. Buprenorphine is a partial agonist at the mu- opioid receptor and an antagonist at the kappa-opioid receptor." ([DailyMed: Sublocade (buprenorphine) prescribing information, Indivior Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6189fb21-9432-45f8-8481-0bfaf3ccde95), label version 2026-07-27; accessed 2026-11-19.) Buprenorphine is known pharmacologically as a mu-opioid receptor partial agonist, but there is no established link between this activity and heme biosynthesis, which is the pathway disturbed in acute intermittent porphyria.

The only publication retrieved is a case report on peri-operative anaesthetic management of a patient who already had the disease. It concerns drug safety around surgery, not treatment of the condition. The high score of 0.9941 is therefore not supported by clinical or mechanistic evidence in the data compiled for this report, and the prediction should be regarded as a hypothesis only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [8301837](https://pubmed.ncbi.nlm.nih.gov/8301837/) | 1993 | Case report | Masui (Japanese Journal of Anesthesiology) | Anaesthetic management of a woman with suspected acute intermittent porphyria undergoing gynaecological cancer surgery; addresses peri-operative care, not treatment of the disease |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2574004 | Buprenorphine Naloxone BNM | Buprenorphine with naloxone | Tab sublingual 2 mg with naloxone 0.5 mg | Yes |
| 2574012 | Buprenorphine Naloxone BNM | Buprenorphine with naloxone | Tab sublingual 8 mg with naloxone 2 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-buprenorphine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for buprenorphine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "BRIXADI is an extended-release formulation of buprenorphine designed for subcutaneous administration. BRIXADI is available in two regimens: weekly and monthly." |
| Distribution | "Buprenorphine is approximately 96% protein bound, primarily to alpha and beta globulin." |
| Elimination | "Buprenorphine is metabolized and eliminated in urine and feces. The apparent terminal plasma half-life of buprenorphine following subcutaneous injection of BRIXADI ranged between 3 to 5 days for BRIXADI (weekly) and 19 to 26 days for BRIXADI (monthly) as a result of the slow release of buprenorphine from the subcutaneous depot." |
| Metabolism | "Buprenorphine undergoes both N-dealkylation to norbuprenorphine and glucuronidation. The N-dealkylation pathway is mediated primarily by the CYP3A4." |
| Excretion | "A mass balance study of buprenorphine showed complete recovery of radiolabel in urine (30%) and feces (69%) collected up to 11 days after dosing. Almost all of the dose was accounted for in terms of buprenorphine, norbuprenorphine, and two unidentified buprenorphine metabolites." |

Source: [DailyMed: Brixadi (buprenorphine) prescribing information, Braeburn Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5d8a8fd0-8619-422a-a664-d1d2e8970f48), label version 2025-12-31; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-buprenorphine-1 -->

## Safety Considerations

- **Drug Interactions**: 264 interactions were identified. Major-level examples include alvimopan, bupropion, morphine, cisapride and dolasetron. Moderate-level examples include famotidine, hyoscyamine, loperamide, aprepitant, atropine, dexamethasone, clarithromycin and cimetidine.

Please refer to the package insert for further safety information, including warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The score is very high, but no clinical trial studies buprenorphine in acute intermittent porphyria, and the single publication is a peri-operative case report. There is no plausible mechanism linking the drug to the disease, so the evidence level is L5.

**To proceed, the following is needed:**
- Mechanism of action data and a plausible biological link to heme biosynthesis
- Package insert warnings and contraindications from Medsafe, as safety screening cannot start without them
- Preclinical or clinical studies that directly test buprenorphine in acute intermittent porphyria
- A safety review of use in porphyria, given the drug's many interactions

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Sublocade (buprenorphine) prescribing information, Indivior Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6189fb21-9432-45f8-8481-0bfaf3ccde95) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Brixadi (buprenorphine) prescribing information, Braeburn Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5d8a8fd0-8619-422a-a664-d1d2e8970f48) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

