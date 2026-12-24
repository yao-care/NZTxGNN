---
layout: default
title: Labetalol
parent: Model Prediction Only (L5)
nav_order: 253
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-24
monitor_inn: "LABETALOL"
predicted_indications: ["malignant hypertensive renal disease", "pulmonary hypertension owing to lung disease and/or hypoxia", "pulmonary hypertension with unclear multifactorial mechanism"]
description: "Labetalol: predicted new indication Malignant hypertensive renal disease (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Labetalol
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Labetalol: Malignant hypertensive renal disease
{: .text-alpha }

## One-Sentence Summary

Labetalol is an antihypertensive originally used to treat hypertensive disorders and hypertension.
but there are **no registered clinical trials** and only **1 publication** (a single case report) behind this prediction, so the evidence rests essentially on the model score.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9908 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for labetalol: "Labetalol has both competitive alpha1-adrenergic blocking and competitive beta-adrenergic blocking activity. In man, the ratio of alpha- to beta-blockade has been estimated to be approximately 1:7 following intravenous administration." ([DailyMed: Labetalol Hcl In Dextrose (labetalol hydrochloride) prescribing information, Hikma Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=99a715a0-4579-410c-b102-7ef6fab8db55), label version 2025-12-19; accessed 2026-11-19.) Based on known pharmacology, labetalol combines alpha-1 and non-selective beta blockade. It is established in hypertension, and a link to severe or malignant hypertension is plausible. Renovascular hypertension is driven largely by renin-angiotensin activation, and beta-blockade reduces renin release.

The predicted indication is largely a severe subtype of the already established hypertension indication, so it is not a distinct repurposing opportunity. The only retrieved publication (PMID 7242419) describes a case of hallucinogen-induced vasculitis with malignant hypertension in which labetalol and minoxidil were used for initial blood pressure control. It does not evaluate renovascular hypertension directly.

The other top predictions are weaker:
- **Malignant hypertensive renal disease** (0.9908): strongly overlaps with the labelled indication, with no trials or literature.
- **Pulmonary hypertension owing to lung disease and/or hypoxia** (0.9908): no established pulmonary vasodilatory mechanism. Non-selective beta-blockade may worsen bronchospasm and hypoxia. The 10 retrieved papers concern systemic or pregnancy-related hypertension, and none evaluates pulmonary hypertension. The score likely reflects the shared term "hypertension".
- **Pulmonary hypertension with unclear multifactorial mechanism** (0.9908): no mechanistic rationale, trials or literature. Beta-blockers are generally used cautiously because of the risk of reduced cardiac output.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [7242419](https://pubmed.ncbi.nlm.nih.gov/7242419/) | 1981 | Case report | Med J Aust | Malignant hypertension in a 20-year-old man after hallucinogen use, with arteritic renal vessel changes. Vasculitis responded to prednisone, and labetalol with minoxidil gave initial blood pressure control. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2604116 | Trandate | Labetalol | Inj 5 mg per ml, 20 ml ampoule | No |
| 2582155 | Trandate | Labetalol | Tab 100 mg | Yes |
| 2708809 | Biocon | Labetalol | Tab 100 mg | Yes |
| 2565579 | Presolol | Labetalol | Tab 200 mg | Yes |
| 2582163 | Trandate | Labetalol | Tab 200 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-labetalol-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for labetalol (listed in the United States as labetalol hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Labetalol hydrochloride is absorbed with peak plasma levels occurring 1 to 2 hours after oral administration. The relative bioavailability of Labetalol Hydrochloride Tablets compared to an oral solution is 100%." |
| Distribution | "Labetalol has been shown to cross the placental barrier in humans. Labetalol is approximately 50% protein bound." |
| Elimination | "The plasma half-life of labetalol following oral administration is about 6 to 8 hours. Steady-state plasma levels of labetalol are reached by about the third day of dosing." |
| Metabolism | "Metabolism of labetalol is mainly through conjugation to glucuronide metabolites." |
| Excretion | "Approximately 55% to 60% of a dose appears in the urine as conjugates or unchanged labetalol within the first 24 hours of dosing. These metabolites are present in plasma and are excreted in the urine and, via the bile, into the feces." |

Source: [DailyMed: labetalol hydrochloride prescribing information, Macleods Pharmaceuticals Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=366134cd-6244-45fc-99f1-0193a0221b3a), label version 2025-10-06; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-labetalol-1 -->

## Safety Considerations

- **Contraindication signals from the knowledge graph** (these are not label text and need confirmation against the package insert): liver failure, liver disease, hepatic coma/encephalopathy, kidney disease, anuria, pancreatitis, gallbladder disease, diabetes mellitus, diabetic ketoacidosis, hypotensive disorder, atrioventricular block, pulmonary emphysema, bronchial disease, gout, systemic lupus erythematosus, anxiety and neurotic disorders, and several electrolyte or metabolic conditions (potassium deficiency, hypercalcaemia, phosphorus metabolism disease, hyperparathyroidism).
- **Drug interactions** (100 interactions recorded; selected examples):
  - Major: epinephrine, dolasetron.
  - Moderate: corticosteroids (hydrocortisone, dexamethasone, betamethasone, budesonide, triamcinolone), anticholinergics (atropine, hyoscyamine, dicyclomine, methscopolamine), morphine, cimetidine, canagliflozin, dapagliflozin, chlorpropamide, and calcium salts.
  - Minor: acetylsalicylic acid, magnesium oxide.

The pulmonary-disease and bronchial-disease signals are particularly relevant to the pulmonary hypertension predictions. Please refer to the package insert for official warnings.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The 0.9908 TxGNN score is a model prediction only. There are no clinical trials, and the single publication is a case report that does not directly address renovascular hypertension. The predicted indications are either subtypes of the already established hypertension indication or, for pulmonary hypertension, mechanistically doubtful and potentially unsafe.

**To proceed, the following is needed:**
- The Medsafe package insert, with warnings and contraindications (currently a blocking gap), to enable safety screening
- Mechanism of action data from DrugBank
- Clinical studies of labetalol in renovascular or malignant hypertension
- Confirmation that the predicted indications are clinically distinct from the existing hypertension indication
- Approved indication text

<!-- review:begin nz-lic-20261106-labetalol-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Approved indication text for the valid injection licence (2604116)" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-labetalol-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "for the valid injection licence (2604116)" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Labetalol Hcl In Dextrose (labetalol hydrochloride) prescribing information, Hikma Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=99a715a0-4579-410c-b102-7ef6fab8db55) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: labetalol hydrochloride prescribing information, Macleods Pharmaceuticals Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=366134cd-6244-45fc-99f1-0193a0221b3a) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

