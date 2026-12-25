---
layout: default
title: Metoclopramide
parent: Model Prediction Only (L5)
nav_order: 294
drugbank_id: DB01233
evidence_level: L5
indication_count: 2
last_modified_at: 2026-11-24
monitor_inn: "Metoclopramide"
predicted_indications: ["gastroduodenitis", "peptic ulcer perforation"]
description: "Metoclopramide: predicted new indication Gastroduodenitis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Metoclopramide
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

## Metoclopramide: Gastroduodenitis
{: .text-alpha }

## One-Sentence Summary

Metoclopramide is a prokinetic and antiemetic drug, originally used for gastroesophageal reflux disease and reflux (peptic) esophagitis.
The TxGNN model predicts it may be effective for **gastric ulcer**, but the supporting evidence is weak: **1 clinical trial** (indirectly relevant) and **20 publications** (mostly general reviews of prokinetic drugs) are currently linked to this prediction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Gastroduodenitis |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for metoclopramide: "Metoclopramide stimulates motility of the upper gastrointestinal tract without stimulating gastric, biliary, or pancreatic secretions. The exact mechanism of action of metoclopramide in the treatment of gastroesophageal reflux and acute and recurrent diabetic gastroparesis has not been fully established." ([DailyMed: Reglan (metoclopramide hydrochloride) prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=de55c133-eb08-4a35-91a2-5dc093027397), label version 2026-02-09; accessed 2026-11-19.) Based on the pharmacology data, metoclopramide acts on dopamine D2 receptors, 5-HT4 receptors and 5-HT3 receptors. It is used as an antiemetic, to treat gastroesophageal reflux disease and to speed gastric emptying. It is a prokinetic drug: D2 antagonism combined with 5-HT4 agonism enhances gastric emptying and can reduce duodenogastric and gastroesophageal reflux.

The link to gastric ulcer is therefore indirect. Delayed gastric emptying or alkaline (bile) reflux may add to symptoms in some ulcer patients, so a prokinetic is plausible as a symptom-oriented adjunct. However, there is no evidence that metoclopramide heals ulcers. Acid suppression and *H. pylori* eradication remain the standard of care. The only supportive laboratory finding is an older rat study (PMID 2730234) reporting ulcer-protective effects in aspirin-induced and pylorus-ligated models, which has not been confirmed in humans. The high TxGNN score is a computational prediction and should be treated as a hypothesis only.

Other predicted indications are weaker still:

- **Gastroduodenitis (0.9990):** supported only by physiological and animal motility studies. Evidence level L4.
- Evidence level L4.
- **Gastrojejunal ulcer (0.9978):** no specific studies. Evidence level L5.
- **Peptic ulcer perforation (0.9978):** a prokinetic has no plausible role here and could be unsafe. This is likely a propagation artefact. Evidence level L5.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT05746377](https://clinicaltrials.gov/study/NCT05746377) | Phase 4 | Unknown | 60 | Double-blind randomized trial of metoclopramide premedication before endoscopy in upper GI bleeding. It tests whether it reduces repeat endoscopy or need for intervention and improves visualization. This is an adjunctive diagnostic use, not ulcer treatment. |

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [786607](https://pubmed.ncbi.nlm.nih.gov/786607/) | 1976 | Review | Drugs | Pharmacology and clinical use of metoclopramide, including easing emergency endoscopy in upper GI haemorrhage |
| [579607](https://pubmed.ncbi.nlm.nih.gov/579607/) | 1978 | Review | Canadian Journal of Surgery | Symposium on medical treatment of peptic ulcer; notes that metoclopramide hastens gastric emptying |
| [2730234](https://pubmed.ncbi.nlm.nih.gov/2730234/) | 1989 | Preclinical (rat) | Arch Int Pharmacodyn Ther | Ulcer-protective and antisecretory effects in aspirin-induced and pylorus-ligated gastric ulcer models, compared with ranitidine |
| [6782467](https://pubmed.ncbi.nlm.nih.gov/6782467/) | 1981 | Randomized crossover study | MMW Munch Med Wochenschr | In 12 healthy men, metoclopramide and domperidone did not significantly change serum gastrin or gastric acid secretion |
| [7017896](https://pubmed.ncbi.nlm.nih.gov/7017896/) | 1981 | Review | Scand J Gastroenterol Suppl | Therapeutic options for duodeno-gastric reflux, including drugs that enhance gastric emptying |
| [8095331](https://pubmed.ncbi.nlm.nih.gov/8095331/) | 1993 | Review | Postgraduate Medicine | Strategies for ulcers and reflux esophagitis that resist standard regimens |
| [38059896](https://pubmed.ncbi.nlm.nih.gov/38059896/) | 2024 | RCT | Am J Gastroenterol | Double-blind RCT of metoclopramide for gastric visualization at endoscopy in active upper GI bleeding |
| [42259699](https://pubmed.ncbi.nlm.nih.gov/42259699/) | 2026 | RCT | Rev Gastroenterol Mex | Triple-blind trial of high-dose IV metoclopramide versus placebo for visualization in acute upper GI bleeding |
| [1551349](https://pubmed.ncbi.nlm.nih.gov/1551349/) | 1992 | Randomized, double-blind physiological study | Dig Dis Sci | In 20 patients with erosive reflux esophagitis, metoclopramide and domperidone did not improve esophageal peristalsis or acid clearance |
| [42127996](https://pubmed.ncbi.nlm.nih.gov/42127996/) | 2026 | Guideline | Endoscopy | ESGE 2026 guideline on peptic ulcer bleeding; a management guideline that does not itself show a role for metoclopramide in ulcer treatment |

Most of the remaining retrieved literature consists of general reviews on prokinetics, dyspepsia and gastroparesis. None shows that metoclopramide heals gastric ulcers.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2690497 | Medsurge | Metoclopramide hydrochloride | Inj 5 mg per ml, 2 ml ampoule | Yes |
| 2528878 | Metoclopramide Actavis 10 | Metoclopramide hydrochloride | Tab 10 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-metoclopramide-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Metoclopramide Actavis 10, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Adults (20 years and over)
> Digestive Disorders
> Metoclopramide Actavis restores normal co-ordination and tone to the upper digestive tract and relieves symptoms of gastroduodenal dysfunction including:
> • Dyspepsia
> • Heartburn
> • Flatulence
> • Sickness
> • Regurgitation of bile

Source: [Metoclopramide Actavis 10 — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/MetoclopramideActavistab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2528878; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-metoclopramide-1 -->

## Cytotoxicity

Not applicable. Metoclopramide is not an antineoplastic drug, so this section is omitted.

<!-- review:begin nz-pk-20261224-metoclopramide-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for metoclopramide (listed in the United States as metoclopramide hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Relative to an intravenous dose of 20 mg, the absolute oral bioavailability of metoclopramide was 80% ± 15.5% as demonstrated in a crossover study of 18 subjects." |
| Distribution | "Metoclopramide is not extensively bound to plasma proteins (about 30%). The whole body volume of distribution is high (about 3.5 L/kg) which suggests extensive distribution of drug to the tissues." |
| Elimination | "The average elimination half-life of metoclopramide in subjects with normal renal function was 5 to 6 hours Metabolism Metoclopramide undergoes enzymatic metabolism via oxidation as well as glucuronide and sulfate conjugation reactions in the liver. Monodeethylmetoclopramide, a major oxidative metabolite, is formed primarily by CYP2D6, an enzyme subject to genetic variability." |
| Excretion | "Approximately 85% of the radioactivity of an orally administered dose appears in the urine within 72 hours. After oral administration of 10 or 20 mg, a mean of 18% and 22% of the dose, respectively, was recovered as free metoclopramide in urine within 36 hours." |

Source: [DailyMed: metoclopramide hydrochloride prescribing information, Lupin Pharmaceuticals,Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=7cd1dc35-2fb2-4f1d-8769-24c3c3aa34fa), label version 2020-12-02; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-metoclopramide-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the current package insert for safety information.

- **Contraindication-related conditions (knowledge graph):** The drug-disease contraindication links in the TxGNN knowledge graph, which are not label text, flag the following conditions:
  - Neurological and movement disorders: epilepsy, Parkinson disease and parkinsonian disorders, tardive dyskinesia, torsion dystonia, neuroleptic malignant syndrome
  - Cardiovascular and endocrine: hypertension, pheochromocytoma and related adrenal or paraganglioma tumours
  - Gastrointestinal: active peptic ulcer disease
  - Organ function: cirrhosis of liver, impaired renal function
  - Metabolic: porphyria, methaemoglobinaemia due to methaemoglobin reductase deficiency
  - Psychiatric: anxiety, neurotic and dysthymic disorders
- **Special concern for this indication:** Because increased GI motility is undesirable when perforation or obstruction is suspected, a prokinetic should not be used in suspected perforation.
- **Receptor pharmacology:** Pharmacology records list D2, 5-HT4 and 5-HT3 receptor activity. Specific drug-drug interaction data are not available.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a high model score, but no study shows that metoclopramide heals gastric ulcers. The evidence level is L4, and the knowledge graph lists active peptic ulcer disease among the contraindication-related conditions.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications, which block any safety screening
- Mechanism of action data (for example from DrugBank)
- Clinical evidence of benefit in gastric ulcer, for example a controlled trial of symptoms or healing, or a clear rationale for an adjunctive role
- Clarification of the knowledge graph contraindication for active peptic ulcer disease

<!-- review:begin nz-lic-20261106-metoclopramide-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the knowledge graph contraindication for active peptic ulcer disease / Confirmation of whether any metoclopramide product is currently marketed in New Zealand, since both licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-metoclopramide-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Confirmation of whether any metoclopramide product is currently marketed in New Zealand, since both licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Reglan (metoclopramide hydrochloride) prescribing information, ANI Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=de55c133-eb08-4a35-91a2-5dc093027397) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: metoclopramide hydrochloride prescribing information, Lupin Pharmaceuticals,Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=7cd1dc35-2fb2-4f1d-8769-24c3c3aa34fa) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Metoclopramide Actavis 10 added as a quotation | Added a sourced section | [Metoclopramide Actavis 10 — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/MetoclopramideActavistab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

