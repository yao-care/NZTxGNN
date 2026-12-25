---
layout: default
title: Methylphenidate
parent: Model Prediction Only (L5)
nav_order: 292
drugbank_id: DB00422
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
monitor_inn: "Methylphenidate"
predicted_indications: ["faciodigitogenital syndrome", "chondromyxoid fibroma", "specific developmental disorder", "dysthymic disorder"]
description: "Methylphenidate: predicted new indication Faciodigitogenital syndrome (evidence level L5). In New Zealand: 18 Pharmac Schedule items"
---

# Methylphenidate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **4** 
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

## Methylphenidate: Faciodigitogenital syndrome
{: .text-alpha }

## One-Sentence Summary

Methylphenidate is a central nervous system stimulant originally used to treat attention deficit hyperactivity disorder (ADHD) and narcolepsy.
The TxGNN model predicts it may be effective for **faciodigitogenital syndrome** (Aarskog-Scott syndrome), but there are currently **0 clinical trials** and **0 publications** supporting this specific prediction.
The score is a model output only, and the evidence is at the prediction level.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Faciodigitogenital syndrome |
| TxGNN Prediction Score | 1.0000 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (18 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 18 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for methylphenidate: "Methylphenidate hydrochloride is a central nervous system (CNS) stimulant. The mode of therapeutic action of METADATE CD in the treatment of ADHD in pediatric patients 6 years of age and older is not known. Methylphenidate blocks the reuptake of norepinephrine and dopamine into the presynaptic neuron and increases the release of these monoamines into the extraneuronal space." ([DailyMed: Metadate Cd (methylphenidate hydrochloride) prescribing information, Lannett Company, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=29f06562-6b6a-4ca6-b62e-d08a45fb3dd4), label version 2026-10-21; accessed 2026-11-19.) Pharmacology records show that methylphenidate acts on the norepinephrine transporter (NET, SLC6A2) and the dopamine transporter (DAT, SLC6A3). This is consistent with its known role as a dopamine and norepinephrine reuptake inhibitor in the central nervous system.

Faciodigitogenital syndrome is a rare X-linked disorder with skeletal and genital anomalies. Some patients also show ADHD-like behavioural features. Any benefit of methylphenidate would therefore be limited to symptomatic behavioural management, not to the underlying disease.

No direct mechanistic link is supported by the available data. The very high TxGNN score reflects a model prediction only, and it should be treated with caution.

Other predictions in the model output are weaker or less plausible for this drug:
- **Specific developmental disorder** (score 0.9999, L4): the literature is almost entirely ADHD-focused, which is already an approved indication. It is indirect evidence for other developmental disorders.
- **Dysthymic disorder** (score 0.9911, L4): there is only indirect evidence from ADHD with comorbid subsyndromal depression. There is no direct evidence in dysthymia as a primary diagnosis.
- **Chondromyxoid fibroma** (score 0.9999, L5): there is no plausible mechanistic link, and this is likely a TxGNN model (deep learning) artefact.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for faciodigitogenital syndrome.

## New Zealand Market Information

The data contain no approved indication text.

<!-- review:begin nz-lic-20261106-methylphenidate-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All 13 licences are currently valid. Five representative licences are listed below. The data contain no approved indication text." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-methylphenidate-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2735075 | Rubifen LA | Methylphenidate hydrochloride | Cap modified-release 10 mg | Yes |
| 2735083 | Rubifen LA | Methylphenidate hydrochloride | Cap modified-release 20 mg | Yes |
| 2735091 | Rubifen LA | Methylphenidate hydrochloride | Cap modified-release 30 mg | Yes |
| 2735105 | Rubifen LA | Methylphenidate hydrochloride | Cap modified-release 40 mg | Yes |
| 2735113 | Rubifen LA | Methylphenidate hydrochloride | Cap modified-release 60 mg | Yes |
| 2567091 | Methylphenidate ER - Teva | Methylphenidate hydrochloride | Tab extended-release 18 mg | Yes |
| 2562774 | Methylphenidate ER - Teva | Methylphenidate hydrochloride | Tab extended-release 27 mg | Yes |
| 2562782 | Methylphenidate ER - Teva | Methylphenidate hydrochloride | Tab extended-release 36 mg | Yes |
| 2562790 | Methylphenidate ER - Teva | Methylphenidate hydrochloride | Tab extended-release 54 mg | Yes |
| 2349329 | Ritalin | Methylphenidate hydrochloride | Tab immediate-release 10 mg | Yes |
| 437204 | Rubifen | Methylphenidate hydrochloride | Tab immediate-release 10 mg | Yes |
| 2227320 | Rubifen | Methylphenidate hydrochloride | Tab immediate-release 20 mg | Yes |
| 2227371 | Rubifen | Methylphenidate hydrochloride | Tab immediate-release 5 mg | Yes |
| 2711176 | Methylphenidate Sandoz XR | Methylphenidate hydrochloride | Tab modified-release 18 mg | Yes |
| 2711184 | Methylphenidate Sandoz XR | Methylphenidate hydrochloride | Tab modified-release 27 mg | Yes |
| 2711192 | Methylphenidate Sandoz XR | Methylphenidate hydrochloride | Tab modified-release 36 mg | Yes |
| 2711206 | Methylphenidate Sandoz XR | Methylphenidate hydrochloride | Tab modified-release 54 mg | Yes |
| 2116782 | Rubifen SR | Methylphenidate hydrochloride | Tab sustained-release 20 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-methylphenidate-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for methylphenidate (listed in the United States as methylphenidate hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The absolute oral bioavailability of methylphenidate in children was 22 ± 8% for d-methylphenidate and 5 ± 3% for l- methylphenidate. The relative bioavailability of methylphenidate hydrochloride extended-release capsules (LA) given once daily is comparable to the same total dose of methylphenidate hydrochloride tablets given in 2 doses 4 hours apart in both children and adults." |
| Distribution | "Binding to plasma proteins is low (10% to 33%). The volume of distribution was 2.65 ± 1.11 L/kg for d- methylphenidate and 1.80 ± 0.91 L/kg for l-methylphenidate." |
| Elimination | "The systemic clearance is 0.40 ± 0.12 L/h/kg for d-methylphenidate and 0.73 ± 0.28 L/h/kg for l-methylphenidate. In studies with methylphenidate hydrochloride extended-release capsules (LA) and methylphenidate hydrochloride tablets in adults, methylphenidate from methylphenidate hydrochloride tablets is eliminated from plasma with an average half-life of about 3.5 hours, (range, 1.3 to 7.7 hours)." |
| Metabolism | "The absolute oral bioavailability of methylphenidate in children was 22 ± 8% for d-methylphenidate and 5 ± 3% for l- methylphenidate, suggesting pronounced presystemic metabolism. Biotransformation of methylphenidate by the carboxylesterase CES1A1 is rapid and extensive leading to the main, de-esterified metabolite α-phenyl-2-piperidine acetic acid (ritalinic acid), which has little or no pharmacologic activity." |
| Excretion | "After oral administration of an immediate release formulation of methylphenidate, 78% to 97% of the dose is excreted in the urine and 1% to 3% in the feces in the form of metabolites within 48 to 96 hours. Only small quantities (less than 1%) of unchanged methylphenidate appear in the urine." |

Source: [DailyMed: Methylphenidate Hydrochloride (La) (methylphenidate hydrochloride) prescribing information, Dr. Reddy's Laboratories Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d8c14df4-ac05-d69d-9308-58a51d568329), label version 2025-09-30; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-methylphenidate-1 -->

<!-- review:begin nz-lsmpc-20261225-methylphenidate-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Rubifen SR, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Attention Deficit/Hyperactivity Disorder (ADHD)
> ADHD was previously known as attention-deficit disorder or minimal brain dysfunction. Other terms used to describe this behavioural syndrome include: hyperkinetic disorder, minimal brain damage, minimal cerebral dysfunction, minor cerebral dysfunction and psycho-organic syndrome of children.

Source: [Rubifen SR — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/r/rubifentabsrtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2116782; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-methylphenidate-1 -->

## Safety Considerations

- **Contraindications flagged in the knowledge graph** (these come from drug-disease relationships in the knowledge graph, not from package insert text):
  - Cardiovascular and cerebrovascular: hypertension, coronary artery disease, myocardial infarction, stroke and cerebral infarction, sudden cardiac arrest, heart conduction disease
  - Psychiatric: bipolar disorder, psychotic disorders (including schizoaffective disorder), anorexia nervosa, substance abuse/dependence
  - Neurological: epilepsy
  - Haematological: thrombocytopenia, leukopenia, anaemia, haemoglobinopathy
  - Other: glaucoma, hyperthyroidism (Graves disease, thyrotoxicosis)
- **Pharmacological interactions**: the drug binds to the norepinephrine transporter (NET) and the dopamine transporter (DAT). These are target interactions, not drug-drug interaction severity ratings.

Please refer to the package insert for full warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score. There are no clinical trials or publications for faciodigitogenital syndrome, and no mechanistic link is supported. In addition, package insert safety data is unavailable.

<!-- review:begin nz-lic-20261106-methylphenidate-2 -->

> **Review correction (2026-11-06)**: Originally stated: "In addition, all 13 New Zealand licences are valid (13 of 13), and package insert safety data is unavailable." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-methylphenidate-2 -->

**To proceed, the following is needed:**
- Mechanism of action data (MOA) from DrugBank
- Medsafe package insert warnings and contraindications
- Case-level or trial evidence in faciodigitogenital syndrome, or a defined behavioural target (for example ADHD-like symptoms in these patients)
- Review of the cardiovascular, psychiatric and seizure-related safety flags for the target population

**Other predictions to consider:** specific developmental disorder and dysthymic disorder (both L4, "Research Question") may be worth exploring as research questions. This would be mainly in patients with comorbid ADHD.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All 13 licences are currently valid. Five representative licences are listed below" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "all 13 New Zealand licences are valid (13 of 13), and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Metadate Cd (methylphenidate hydrochloride) prescribing information, Lannett Company, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=29f06562-6b6a-4ca6-b62e-d08a45fb3dd4) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Methylphenidate Hydrochloride (La) (methylphenidate hydrochloride) prescribing information, Dr. Reddy's Laboratories Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d8c14df4-ac05-d69d-9308-58a51d568329) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Rubifen SR added as a quotation | Added a sourced section | [Rubifen SR — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/r/rubifentabsrtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

