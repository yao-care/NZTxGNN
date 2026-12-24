---
layout: default
title: Trametinib
parent: Model Prediction Only (L5)
nav_order: 459
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
monitor_inn: "TRAMETINIB"
predicted_indications: ["choroideremia"]
description: "Trametinib: predicted new indication Choroideremia (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Trametinib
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

## Trametinib: Choroideremia
{: .text-alpha }

## One-Sentence Summary

Trametinib is a MEK1/2 inhibitor originally used to treat BRAF-mutant metastatic melanoma.
The TxGNN model predicts it may be effective for **choroideremia**, a hereditary retinal degeneration.
This prediction currently has **0 clinical trials** and **0 publications** supporting it, so it rests on the model score alone.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Choroideremia |
| TxGNN Prediction Score | 0.9931 |
| Evidence Level | L5 (model prediction only) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

Trametinib targets mitogen-activated protein kinase kinase 1 and 2 (MEK1/MEK2, encoded by *MAP2K1* and *MAP2K2*). It is used against BRAF V600-mutant melanoma, where it is often combined with dabrafenib. The data compiled for this report did not include a full mechanism-of-action description, but the target information above is available.

The link between the original and predicted indications is weak. Choroideremia is an X-linked retinal degeneration caused by loss of the *CHM* gene (REP1 protein), which disrupts Rab protein prenylation. No established connection exists between this disease and MAPK/MEK pathway inhibition. The high TxGNN score (0.9931) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. There is no trial or literature support, so it is most likely a model artefact rather than a true therapeutic signal.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2483254 | Mekinist | Trametinib | Tab 0.5 mg | Yes |
| 2483262 | Mekinist | Trametinib | Tab 2 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Targeted therapy (MEK inhibitor, kinase inhibitor class) |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Please refer to the package insert warnings and precautions |
| Handling Protection | Please refer to the package insert warnings and precautions |

---

<!-- review:begin nz-pk-20261224-trametinib-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for trametinib. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The median time to achieve peak plasma concentrations (T max ) is 1.5 hours post-dose. The mean absolute bioavailability of MEKINIST tablets is 72% and MEKINIST for oral solution is 81%." |
| Distribution | "Trametinib is 97.4% bound to human plasma proteins. The apparent volume of distribution (V c /F) is 214 L." |
| Elimination | "The estimated elimination half-life is 3.9 to 4.8 days. The apparent clearance is 4.9 L/h." |
| Metabolism | "Trametinib is metabolized predominantly via deacetylation alone or with mono-oxygenation or in combination with glucuronidation biotransformation pathways in vitro. Deacetylation is mediated by carboxylesterases (i.e., carboxylesterase 1b/c and 2) and may also be mediated by other hydrolytic enzymes." |
| Excretion | "Following oral administration of [ 14 C]-trametinib, greater than 80% of excreted radioactivity was recovered in the feces while less than 20% of excreted radioactivity was recovered in the urine with less than 0.1% of the excreted dose as parent." |

Source: [DailyMed: Mekinist (trametinib) prescribing information, Novartis Pharmaceuticals Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0002ad27-779d-42ab-83b5-bc65453412a1), label version 2026-05-07; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-trametinib-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction screen identified 15 moderate-level interactions. The interacting drugs are:
  - Fostamatinib
  - Elagolix
  - Apalutamide
  - Brigatinib
  - Dabrafenib
  - Encorafenib
  - Isavuconazonium
  - Lasmiditan
  - Midostaurin
  - Sarecycline
  - Enzalutamide
  - Erdafitinib
  - Gilteritinib
  - Idelalisib
  - Tucatinib

For other safety information, please refer to the package insert.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only support for choroideremia is a model score. There are no trials or publications, and the disease biology (defective Rab prenylation caused by *CHM* loss) has no recognised link to MEK inhibition.

<!-- review:begin nz-lic-20261106-trametinib-1 -->

> **Review correction (2026-11-06)**: Originally stated: "There are no trials or publications, and the disease biology (defective Rab prenylation caused by *CHM* loss) has no recognised link to MEK inhibition. In addition, trametinib is marketed in New Zealand, with 2 of 2 authorizations valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-trametinib-1 -->

Other predictions for trametinib have more support, though all of them stay within melanoma, close to the original indication. The most advanced is non-cutaneous melanoma, with a Phase 2 trial in BRAF non-V600-mutant melanoma (NCT02296112) and several dabrafenib/trametinib combination studies, for an evidence level of L2. Nodular malignant melanoma has observational literature (L3). Choroideremia was ranked first by TxGNN score only.

**To proceed, the following is needed:**
- Experimental or preclinical evidence that MEK/MAPK inhibition affects the choroideremia disease process (for example retinal pigment epithelium or photoreceptor models)
- Package insert warnings and contraindications for trametinib
- A review of ocular safety, since MEK inhibitors can cause retinal toxicity
- If prioritising by evidence, shift attention to the melanoma-related predictions above

<!-- review:begin nz-lic-20261106-trametinib-2 -->

> **Review correction (2026-11-06)**: Originally stated: "A review of ocular safety, since MEK inhibitors can cause retinal toxicity / Confirmation of the regulatory pathway, given that the New Zealand authorizations are cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-trametinib-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "In addition, trametinib is marketed in New Zealand, with 2 of 2 authorizations valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Confirmation of the regulatory pathway, given that the New Zealand authorizations are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Mekinist (trametinib) prescribing information, Novartis Pharmaceuticals Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=0002ad27-779d-42ab-83b5-bc65453412a1) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

