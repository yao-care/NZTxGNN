---
layout: default
title: Fentanyl
parent: Model Prediction Only (L5)
nav_order: 196
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-24
monitor_inn: "FENTANYL"
predicted_indications: ["nephrogenic syndrome of inappropriate antidiuresis", "Tourette syndrome"]
description: "Fentanyl: predicted new indication Nephrogenic syndrome of inappropriate antidiuresis (evidence level L5). In New Zealand: 7 Pharmac Schedule items"
---

# Fentanyl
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

## Fentanyl: Nephrogenic syndrome of inappropriate antidiuresis
{: .text-alpha }

## One-Sentence Summary

Fentanyl is a potent opioid (mu-opioid receptor agonist) that is marketed in New Zealand as transdermal patches and an injectable.
The TxGNN model predicts it may be effective for **Nephrogenic Syndrome of Inappropriate Antidiuresis (NSIAD)**, but there are **0 clinical trials** and **0 publications** supporting this direction.
This is a model-only prediction (evidence level L5) and the recommendation is **Hold**.

<!-- review:begin nz-lic-20261106-fentanyl-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Fentanyl is a potent opioid (mu-opioid receptor agonist) that is marketed in New Zealand as transdermal patches and an injectable, with 7 valid licences out of 7." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fentanyl-1 -->

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Nephrogenic syndrome of inappropriate antidiuresis |
| TxGNN Prediction Score | 0.9946 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (7 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 7 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for fentanyl: "Fentanyl Citrate Injection is an opioid agonist, whose principal actions of therapeutic value are analgesia and sedation." ([DailyMed: fentanyl citrate prescribing information, Phlow Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=58dcd3f7-e3d8-4929-a186-8f680a51ff11), label version 2026-10-23; accessed 2026-11-19.) Fentanyl is known as a potent mu-opioid receptor agonist used for analgesia, but this comes from general pharmacological knowledge rather than the compiled data.

The review of the prediction found **no credible mechanistic link** to the new indication. NSIAD is caused by gain-of-function mutations in the vasopressin V2 receptor (AVPR2), which cause water retention independent of vasopressin. Opioids can indirectly promote ADH release and cause SIADH-like effects, which would worsen rather than treat antidiuresis.

The high TxGNN score (0.9946) is a computational output only and is not backed by pharmacological rationale, trials, or literature. It should not be treated as evidence of efficacy.

**Second-ranked prediction (for reference):** Tourette syndrome (TxGNN score 0.9905, also L5, Hold). The link is weak and speculative: the opioid system modulates dopaminergic and striatal circuits involved in tic disorders. However, fentanyl's high abuse liability, respiratory depression risk, and tolerance/dependence make the risk-benefit profile unfavorable for a chronic, often pediatric-onset condition that already has safer options (alpha-2 agonists, antipsychotics, VMAT2 inhibitors, CBIT behavioral therapy). No trials or literature support it either.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

<!-- review:begin nz-lic-20261106-fentanyl-2 -->

> **Review correction (2026-11-06)**: Originally stated: "All 7 authorizations below are valid. The license records contain no approved indication text." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fentanyl-2 -->

<!-- review:begin nz-lic-20261106-fentanyl-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Two further cancelled authorizations (Boucher and Muir injection, 50 mcg per ml, 2 ml and 10 ml ampoules; 2381176 and 2381168) are not shown in the table above." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-fentanyl-3 -->

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2381168 | Boucher and Muir | Fentanyl | Inj 50 mcg per ml, 10 ml ampoule | Yes |
| 2381176 | Boucher and Muir | Fentanyl | Inj 50 mcg per ml, 2 ml ampoule | Yes |
| 2472910 | Fentanyl Sandoz | Fentanyl | Patch 100 mcg per hour | Yes |
| 2688824 | Fentanyl Sandoz | Fentanyl | Patch 12 mcg per hour | Yes |
| 2472880 | Fentanyl Sandoz | Fentanyl | Patch 25 mcg per hour | Yes |
| 2472899 | Fentanyl Sandoz | Fentanyl | Patch 50 mcg per hour | Yes |
| 2472902 | Fentanyl Sandoz | Fentanyl | Patch 75 mcg per hour | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-fentanyl-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for fentanyl (listed in the United States as fentanyl citrate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Fentanyl plasma protein binding capacity increases with increasing ionization of the drug. Alterations in pH may affect its distribution between plasma and the central nervous system." |
| Elimination | "The terminal elimination half-life is 219 minutes. Fentanyl, which is primarily transformed in the liver, demonstrates a high first pass clearance and releases approximately 75% of an intravenous dose in urine, mostly as metabolites with less than 10% representing the unchanged drug." |

Source: [DailyMed: fentanyl citrate prescribing information, Phlow Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=58dcd3f7-e3d8-4929-a186-8f680a51ff11), label version 2026-10-23; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-fentanyl-1 -->

<!-- review:begin nz-lsmpc-20261225-fentanyl-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Fentanyl Sandoz, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Fentanyl Sandoz is indicated in the management of chronic cancer pain.
> Fentanyl Sandoz is also indicated in the management of opioid-responsive chronic severe pain of non-malignant origin in opioid tolerant patients, after other conservative methods of analgesia have been tried.

Source: [Fentanyl Sandoz — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/fentanylsandozpatch.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2472880; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-fentanyl-1 -->

## Safety Considerations

- **Disease associations flagged by the knowledge graph (not label text):** The TxGNN knowledge graph lists contraindication links with conditions including hypertension, orthostatic hypotension and other hypotensive disorders, long QT syndrome and torsades de pointes, liver failure and liver disease, kidney disease, chronic obstructive pulmonary disease, asthma, pancreatitis, gallbladder disease, inflammatory bowel disease, benign prostatic hyperplasia, anxiety and neurotic disorders, potassium deficiency, and substance abuse/dependence.
- **Drug Interactions:** 100 interactions were found. Examples of **Major** interactions: alvimopan, aprepitant, bupropion, clarithromycin, clotrimazole, dexamethasone, dexfenfluramine, fenfluramine, dolasetron, granisetron, lorcaserin. Examples of **Moderate** interactions: atropine, cimetidine, clidinium, dicyclomine, dronabinol, eluxadoline, glycerol phenylbutyrate, glycopyrronium, hyoscyamine.

Package insert warnings and contraindications were not available; please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score, with no clinical trials, no literature, and no plausible mechanism. Pharmacologically, opioids may worsen antidiuresis.

**To proceed, the following is needed:**
- Package insert warnings and contraindications (from Medsafe) to complete safety screening
- Mechanism of action data (from DrugBank)
- A credible mechanistic hypothesis linking mu-opioid agonism to AVPR2-driven antidiuresis, followed by preclinical support
- Any clinical or preclinical literature for the predicted indications (NSIAD or Tourette syndrome)

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "with 7 valid licences out of 7" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "All 7 authorizations below are valid. The license records contain no approved indication text" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Two further cancelled authorizations (Boucher and Muir injection, 50 mcg per ml, 2 ml and 10 ml ampoules; 2381176 and 2381168) are not shown" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: fentanyl citrate prescribing information, Phlow Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=58dcd3f7-e3d8-4929-a186-8f680a51ff11) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: fentanyl citrate prescribing information, Phlow Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=58dcd3f7-e3d8-4929-a186-8f680a51ff11) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Fentanyl Sandoz added as a quotation | Added a sourced section | [Fentanyl Sandoz — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/fentanylsandozpatch.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

