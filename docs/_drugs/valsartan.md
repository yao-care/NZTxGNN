---
layout: default
title: Valsartan
parent: Model Prediction Only (L5)
nav_order: 475
evidence_level: L5
indication_count: 6
last_modified_at: 2026-11-24
monitor_inn: "valsartan"
predicted_indications: ["malignant hypertensive renal disease", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "Braddock syndrome", "chronic pulmonary heart disease", "Prinzmetal angina"]
description: "Valsartan: predicted new indication Malignant hypertensive renal disease (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Valsartan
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

## Valsartan: Malignant hypertensive renal disease
{: .text-alpha }

## One-Sentence Summary

Valsartan is an angiotensin II receptor blocker.
The TxGNN model predicts it may be useful for **malignant hypertensive renal disease**, with a score of 0.9997.
No clinical trials directly study this use, and the only publication retrieved examines a different drug in a preclinical model, so evidence is at the model-prediction level.

<!-- review:begin nz-lic-20261106-valsartan-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Valsartan is an angiotensin II receptor blocker. In New Zealand it is currently licensed within sacubitril/valsartan combination products." Removed: it described the products as single-ingredient or combination products in a way that did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-valsartan-2 -->

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9997 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for valsartan: "Angiotensin II is formed from angiotensin I in a reaction catalyzed by angiotensin-converting enzyme (ACE, kininase II). Angiotensin II is the principal pressor agent of the renin-angiotensin system, with effects that include vasoconstriction, stimulation of synthesis and release of aldosterone, cardiac stimulation, and renal reabsorption of sodium. […] Diovan (valsartan) blocks the vasoconstrictor and aldosterone-secreting effects of angiotensin II by selectively blocking the binding of angiotensin II to the AT 1 receptor in many tissues, such as vascular smooth muscle and the adrenal gland." ([DailyMed: Diovan (valsartan) prescribing information, Novartis Pharmaceuticals Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5ddba454-f3e6-43c2-a7a6-58365d297213), label version 2026-08-11; accessed 2026-11-20.) Valsartan is known as a class member that blocks the angiotensin II type 1 receptor, which is part of the renin-angiotensin system.

The renin-angiotensin system is strongly implicated in the kidney injury that accompanies severe, poorly controlled high blood pressure. Blocking it is therefore biologically plausible as a way to protect the kidney. This is a class-level argument, however. The data compiled for this report contain no study of valsartan in malignant hypertensive renal disease. The one publication retrieved studies avosentan, an endothelin antagonist, so it is only indirect, class-adjacent support. The high prediction score reflects a computational pattern and is not itself clinical evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [24368192](https://pubmed.ncbi.nlm.nih.gov/24368192/) | 2014 | Preclinical (different drug: avosentan) | Pharmacological Research | In rats overexpressing human renin and angiotensinogen genes, the endothelin antagonist avosentan protected against hypertensive nephropathy at doses below those causing fluid retention. Valsartan was not studied. |

## New Zealand Market Information

The licences below are for sacubitril/valsartan combination products. They do not describe the approval of valsartan as a single ingredient.

<!-- review:begin nz-lic-20261106-valsartan-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All three licences are currently valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-valsartan-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2554720 | Entresto 24/26 | Sacubitril with valsartan | Tab 24.3 mg with valsartan 25.7 mg | Yes |
| 2554739 | Entresto 49/51 | Sacubitril with valsartan | Tab 48.6 mg with valsartan 51.4 mg | Yes |
| 2554747 | Entresto 97/103 | Sacubitril with valsartan | Tab 97.2 mg with valsartan 102.8 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-valsartan-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for valsartan. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "In healthy volunteers, valsartan peak plasma concentration is reached 2 to 4 hours after dosing. Valsartan shows bi-exponential decay kinetics following intravenous administration, with an average elimination half-life of about 6 hours." |
| Distribution | "The steady state volume of distribution of valsartan after intravenous administration is small (17 L), indicating that valsartan does not distribute into tissues extensively. Valsartan is highly bound to serum proteins (95%), mainly serum albumin." |
| Metabolism | "The primary metabolite, accounting for about 9% of dose, is valeryl 4-hydroxy valsartan. In vitro metabolism studies involving recombinant CYP 450 enzymes indicated that the CYP 2C9 isoenzyme is responsible for the formation of valeryl-4-hydroxy valsartan." |
| Excretion | "Valsartan, when administered as an oral solution, is primarily recovered in feces (about 83% of dose) and urine (about 13% of dose). The recovery is mainly as unchanged drug, with only about 20% of dose recovered as metabolites." |

Source: [DailyMed: valsartan prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=7aaa0a16-d7c6-4952-aa27-0b4b8982dc5f), label version 2026-08-04; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-valsartan-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the package insert for these.

**Drug Interactions** (254 interactions recorded; main ones listed):
- **Major:** potassium chloride and potassium bicarbonate, which carry a risk of raised blood potassium.
- **Moderate:** hydrocortisone, eluxadoline, exenatide, polyethylene glycol with electrolytes, and numerous insulin products (human, aspart, degludec, detemir, glargine, glulisine, lispro and others).

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The evidence level is L5. No study in the compiled data tests valsartan in malignant hypertensive renal disease, and the only related paper is a preclinical study of a different drug. A high model score alone does not justify advancing this use.

**To proceed, the following is needed:**
- Studies, preclinical or clinical, that directly test valsartan in malignant hypertensive renal disease
- Detailed mechanism of action data for valsartan
- Package insert warnings and contraindications from Medsafe, to enable a safety screen
- A kidney and potassium monitoring plan, given the major potassium-related interactions

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All three licences are currently valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "In New Zealand it is currently licensed within sacubitril/valsartan combination products" | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data is not currently available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Diovan (valsartan) prescribing information, Novartis Pharmaceuticals Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5ddba454-f3e6-43c2-a7a6-58365d297213) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: valsartan prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=7aaa0a16-d7c6-4952-aa27-0b4b8982dc5f) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

